package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	// endpointHeader is the contract header. Envoy routes the request to the
	// value carried here, and the same value is mirrored into dynamic metadata.
	endpointHeader = "x-gateway-destination-endpoint"
	// subsetKey is the GIE subset hint. It normally arrives inside
	// filter_metadata["envoy.lb.subset_hint"], but we search the whole metadata
	// tree so a slightly different namespace still works.
	subsetKey = "x-gateway-destination-endpoint-subset"
)

// ExtProcServer implements extprocv3.ExternalProcessorServer. It only makes a
// decision on the request-headers phase. Request bodies are never read: audio
// uploads are large and ext_proc body streaming would add latency and memory
// pressure for no routing benefit.
type ExtProcServer struct {
	picker     *Picker
	objectives *ObjectiveCache
	metrics    *Metrics
	logger     *slog.Logger
}

func NewExtProcServer(picker *Picker, metrics *Metrics, logger *slog.Logger) *ExtProcServer {
	return &ExtProcServer{picker: picker, metrics: metrics, logger: logger}
}

// WithObjectives attaches the InferenceObjective priority cache. It is a
// separate setter so existing tests and embedders of NewExtProcServer keep
// working, and so a local run without K8s can leave priorities at 0.
func (s *ExtProcServer) WithObjectives(cache *ObjectiveCache) *ExtProcServer {
	s.objectives = cache
	return s
}

func (s *ExtProcServer) Process(stream extprocv3.ExternalProcessor_ProcessServer) (procErr error) {
	var picked string
	defer func() {
		// If the stream dies before the response-headers phase (client reset,
		// gateway timeout, ...), still balance the in-flight counter.
		if picked != "" {
			s.picker.Release(picked)
		}
		// A panic in a picker plugin must not take the whole EPP down: the
		// gateway then hits "no healthy upstream" for every request until the
		// pod restarts. Convert it into a stream error so ext_proc fails open
		// (failureMode: FailOpen) and traffic keeps flowing.
		if r := recover(); r != nil {
			s.logger.Error("ext_proc panic", "panic", r, "stack", string(debug.Stack()))
			s.metrics.PickErrors.Inc()
			procErr = status.Error(codes.Internal, "internal ext_proc error")
		}
	}()

	for {
		req, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		// Observability mode explicitly asks the server not to respond.
		if req.GetObservabilityMode() {
			continue
		}

		var resp *extprocv3.ProcessingResponse
		switch req.GetRequest().(type) {
		case *extprocv3.ProcessingRequest_RequestHeaders:
			if picked != "" {
				s.picker.Release(picked)
				picked = ""
			}
			resp, picked = s.handleRequestHeaders(req)

		case *extprocv3.ProcessingRequest_ResponseHeaders:
			if picked != "" {
				s.picker.Release(picked)
				picked = ""
			}
			resp = &extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_ResponseHeaders{
					ResponseHeaders: &extprocv3.HeadersResponse{
						Response: &extprocv3.CommonResponse{},
					},
				},
			}

		case *extprocv3.ProcessingRequest_RequestBody:
			// FULL_DUPLEX_STREAMED: the data plane does NOT forward the chunk
			// itself, it injects whatever the processor sends back through
			// body_mutation.streamed_response. Echo every chunk verbatim (never
			// parse it) or the body stalls and the request fails with UPE.
			body := req.GetRequestBody()
			resp = &extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_RequestBody{
					RequestBody: &extprocv3.BodyResponse{
						Response: &extprocv3.CommonResponse{
							BodyMutation: &extprocv3.BodyMutation{
								Mutation: &extprocv3.BodyMutation_StreamedResponse{
									StreamedResponse: &extprocv3.StreamedBodyResponse{
										Body:        body.GetBody(),
										EndOfStream: body.GetEndOfStream(),
									},
								},
							},
						},
					},
				},
			}

		case *extprocv3.ProcessingRequest_ResponseBody:
			body := req.GetResponseBody()
			resp = &extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_ResponseBody{
					ResponseBody: &extprocv3.BodyResponse{
						Response: &extprocv3.CommonResponse{
							BodyMutation: &extprocv3.BodyMutation{
								Mutation: &extprocv3.BodyMutation_StreamedResponse{
									StreamedResponse: &extprocv3.StreamedBodyResponse{
										Body:        body.GetBody(),
										EndOfStream: body.GetEndOfStream(),
									},
								},
							},
						},
					},
				},
			}

		case *extprocv3.ProcessingRequest_RequestTrailers:
			resp = &extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_RequestTrailers{
					RequestTrailers: &extprocv3.TrailersResponse{},
				},
			}

		case *extprocv3.ProcessingRequest_ResponseTrailers:
			resp = &extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_ResponseTrailers{
					ResponseTrailers: &extprocv3.TrailersResponse{},
				},
			}

		default:
			resp = &extprocv3.ProcessingResponse{}
		}

		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// handleRequestHeaders picks an endpoint and builds the ext_proc response. The
// returned address is stream state so the response-headers phase can decrement
// it. On failure the response is an ImmediateResponse (503 or 429).
func (s *ExtProcServer) handleRequestHeaders(req *extprocv3.ProcessingRequest) (*extprocv3.ProcessingResponse, string) {
	start := time.Now()
	subset := extractSubset(req)
	objective := objectiveName(req)
	prio := 0
	if objective != "" && s.objectives != nil {
		prio = s.objectives.Priority(objective)
	}
	snap, err := s.picker.PickWithPriority(subset, prio)
	s.metrics.ObservePickWithPriority(time.Since(start), err, prio)
	if err != nil {
		code := StatusCodeForError(err)
		s.logger.Debug("endpoint pick failed",
			"err", err, "status", code,
			"objective", objective, "priority", prio, "priority_class", priorityLabel(prio),
			"subset_present", subset.Present, "subset_size", len(subset.Addrs))
		return immediateResponse(code, err.Error()), ""
	}
	s.logger.Debug("endpoint picked",
		"endpoint", snap.Addr, "score", s.picker.Score(snap),
		"objective", objective, "priority", prio, "priority_class", priorityLabel(prio))
	return endpointResponse(snap.Addr), snap.Addr
}

// endpointResponse mirrors the endpoint into both places required by the
// contract: the request header Envoy routes on, and dynamic metadata read by
// gateway access logs / policies. The metadata contains the canonical
// envoy.lb-wrapped form plus a flat alias with exactly the same value.
func endpointResponse(addr string) *extprocv3.ProcessingResponse {
	return &extprocv3.ProcessingResponse{
		Response: &extprocv3.ProcessingResponse_RequestHeaders{
			RequestHeaders: &extprocv3.HeadersResponse{
				Response: &extprocv3.CommonResponse{
					HeaderMutation: &extprocv3.HeaderMutation{
						SetHeaders: []*corev3.HeaderValueOption{{
							Header: &corev3.HeaderValue{
								Key:      endpointHeader,
								RawValue: []byte(addr),
							},
							AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
						}},
					},
				},
			},
		},
		DynamicMetadata: endpointDynamicMetadata(addr),
	}
}

func endpointDynamicMetadata(addr string) *structpb.Struct {
	st, err := structpb.NewStruct(map[string]any{
		"envoy.lb": map[string]any{
			endpointHeader: addr,
		},
		endpointHeader: addr,
	})
	if err != nil {
		// Unreachable for string-only maps, but never fail routing on metadata.
		return nil
	}
	return st
}

func immediateResponse(code int, message string) *extprocv3.ProcessingResponse {
	status := typev3.StatusCode_InternalServerError
	switch code {
	case 429:
		status = typev3.StatusCode_TooManyRequests
	case 503:
		status = typev3.StatusCode_ServiceUnavailable
	}
	return &extprocv3.ProcessingResponse{
		Response: &extprocv3.ProcessingResponse_ImmediateResponse{
			ImmediateResponse: &extprocv3.ImmediateResponse{
				Status:  &typev3.HttpStatus{Code: status},
				Body:    []byte(message),
				Details: message,
			},
		},
	}
}

// extractSubset looks for the GIE subset hint in filter metadata, request
// attributes, and finally the request header with the same name. Presence is
// tracked separately from content: a present-but-empty hint must produce 503,
// not fall back to the full pool.
func extractSubset(req *extprocv3.ProcessingRequest) Subset {
	if md := req.GetMetadataContext(); md != nil {
		names := make([]string, 0, len(md.GetFilterMetadata()))
		for ns := range md.GetFilterMetadata() {
			names = append(names, ns)
		}
		sort.Strings(names)
		for _, ns := range names {
			if addrs, present := findSubset(md.GetFilterMetadata()[ns].GetFields()); present {
				return Subset{Present: true, Addrs: addrs}
			}
		}
	}

	attrs := req.GetAttributes()
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if addrs, present := findSubset(attrs[k].GetFields()); present {
			return Subset{Present: true, Addrs: addrs}
		}
	}

	if h := req.GetRequestHeaders(); h != nil {
		for _, hv := range h.GetHeaders().GetHeaders() {
			if strings.EqualFold(hv.GetKey(), subsetKey) {
				return Subset{Present: true, Addrs: parseSubsetString(headerValue(hv))}
			}
		}
	}
	return Subset{}
}

// findSubset walks a structpb tree. Metadata is a nested map-of-maps, and the
// exact outer namespace varies by gateway version, so matching on the leaf key
// is more robust than assuming filterMetadata["envoy.lb.subset_hint"].
func findSubset(fields map[string]*structpb.Value) ([]string, bool) {
	if v, ok := fields[subsetKey]; ok {
		return subsetValue(v), true
	}
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := fields[k]
		switch kind := v.GetKind().(type) {
		case *structpb.Value_StructValue:
			if addrs, present := findSubset(kind.StructValue.GetFields()); present {
				return addrs, true
			}
		case *structpb.Value_ListValue:
			for _, item := range kind.ListValue.GetValues() {
				if sv := item.GetStructValue(); sv != nil {
					if addrs, present := findSubset(sv.GetFields()); present {
						return addrs, true
					}
				}
			}
		}
	}
	return nil, false
}

func subsetValue(v *structpb.Value) []string {
	switch kind := v.GetKind().(type) {
	case *structpb.Value_ListValue:
		out := make([]string, 0, len(kind.ListValue.GetValues()))
		for _, item := range kind.ListValue.GetValues() {
			if s := item.GetStringValue(); s != "" {
				out = append(out, s)
			}
		}
		return out
	case *structpb.Value_StringValue:
		return parseSubsetString(kind.StringValue)
	default:
		return nil
	}
}

func parseSubsetString(raw string) []string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	if strings.HasPrefix(s, "[") {
		var arr []string
		if err := json.Unmarshal([]byte(s), &arr); err == nil {
			return arr
		}
	}
	if strings.Contains(s, ",") {
		return strings.Split(s, ",")
	}
	return []string{s}
}

func headerValue(hv *corev3.HeaderValue) string {
	if hv == nil {
		return ""
	}
	if len(hv.GetRawValue()) > 0 {
		return string(hv.GetRawValue())
	}
	return hv.GetValue()
}
