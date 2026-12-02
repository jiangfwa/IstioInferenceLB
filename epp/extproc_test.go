package main

import (
	"context"
	"io"
	"log/slog"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestEndpointResponseHeaderAndMetadataMatch(t *testing.T) {
	const addr = "10.0.0.7:50051"
	resp := endpointResponse(addr)

	hr := resp.GetRequestHeaders()
	if hr == nil || hr.GetResponse() == nil {
		t.Fatal("missing request-headers response")
	}
	set := hr.GetResponse().GetHeaderMutation().GetSetHeaders()
	if len(set) != 1 {
		t.Fatalf("set_headers len = %d, want 1", len(set))
	}
	if set[0].GetHeader().GetKey() != endpointHeader {
		t.Fatalf("header key = %q, want %q", set[0].GetHeader().GetKey(), endpointHeader)
	}
	if got := string(set[0].GetHeader().GetRawValue()); got != addr {
		t.Fatalf("header value = %q, want %q", got, addr)
	}

	md := resp.GetDynamicMetadata()
	if md == nil {
		t.Fatal("missing dynamic metadata")
	}
	flat := md.GetFields()[endpointHeader].GetStringValue()
	if flat != addr {
		t.Fatalf("flat metadata = %q, want %q", flat, addr)
	}
	lb := md.GetFields()["envoy.lb"].GetStructValue()
	if lb == nil {
		t.Fatal("missing envoy.lb namespace in dynamic metadata")
	}
	nested := lb.GetFields()[endpointHeader].GetStringValue()
	if nested != addr {
		t.Fatalf("envoy.lb metadata = %q, want %q", nested, addr)
	}

	// Istio sets allow_mode_override=false on the ext_proc filter, so the
	// picker must not answer with a ProcessingMode.
	if resp.GetModeOverride() != nil {
		t.Fatalf("unexpected mode override: %v", resp.GetModeOverride())
	}
}

func TestExtractSubsetFromNestedFilterMetadata(t *testing.T) {
	req := &extprocv3.ProcessingRequest{
		MetadataContext: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{
				"envoy.lb.subset_hint": mustStruct(t, map[string]any{
					subsetKey: []any{"10.0.0.1:50051", "10.0.0.2:50051"},
				}),
			},
		},
	}
	got := extractSubset(req)
	if !got.Present {
		t.Fatal("subset should be present")
	}
	if len(got.Addrs) != 2 || got.Addrs[0] != "10.0.0.1:50051" || got.Addrs[1] != "10.0.0.2:50051" {
		t.Fatalf("subset = %#v", got.Addrs)
	}
}

func TestExtractEmptySubsetIsPresent(t *testing.T) {
	req := &extprocv3.ProcessingRequest{
		MetadataContext: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{
				"envoy.lb.subset_hint": mustStruct(t, map[string]any{subsetKey: []any{}}),
			},
		},
	}
	got := extractSubset(req)
	if !got.Present {
		t.Fatal("empty subset must still be present (=> 503, no fallback)")
	}
	if len(got.Addrs) != 0 {
		t.Fatalf("subset = %#v, want empty", got.Addrs)
	}
}

func TestExtractSubsetAbsent(t *testing.T) {
	req := &extprocv3.ProcessingRequest{
		MetadataContext: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{
				"some.other.filter": mustStruct(t, map[string]any{"foo": "bar"}),
			},
		},
	}
	if got := extractSubset(req); got.Present {
		t.Fatalf("subset unexpectedly present: %#v", got)
	}
}

func TestExtractSubsetFromRequestHeader(t *testing.T) {
	req := &extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extprocv3.HttpHeaders{
				Headers: &corev3.HeaderMap{Headers: []*corev3.HeaderValue{{
					Key:   subsetKey,
					Value: "10.0.0.1:50051, 10.0.0.2:50051",
				}}},
			},
		},
	}
	got := extractSubset(req)
	if !got.Present || len(got.Addrs) != 2 {
		t.Fatalf("subset = %#v", got)
	}
}

func TestImmediateResponseStatus(t *testing.T) {
	cases := []struct {
		code int
		want typev3.StatusCode
	}{
		{503, typev3.StatusCode_ServiceUnavailable},
		{429, typev3.StatusCode_TooManyRequests},
	}
	for _, tc := range cases {
		resp := immediateResponse(tc.code, "no capacity")
		im := resp.GetImmediateResponse()
		if im == nil {
			t.Fatalf("code %d: missing immediate response", tc.code)
		}
		if got := im.GetStatus().GetCode(); got != tc.want {
			t.Fatalf("code %d: status = %s, want %s", tc.code, got, tc.want)
		}
		if len(im.GetBody()) == 0 {
			t.Fatalf("code %d: empty error body", tc.code)
		}
	}
}

func TestProcessPicksHeadersAndReleasesOnResponseHeaders(t *testing.T) {
	reg := registryWith(t, snap("10.0.0.1:50051", 0, 0, 0, 0, true, true))
	picker := NewPicker(reg, DefaultWeights(), 48)
	server := NewExtProcServer(picker, NewMetrics(), testLogger())

	stream := &fakeStream{ctx: context.Background(), requests: []*extprocv3.ProcessingRequest{
		{
			Request: &extprocv3.ProcessingRequest_RequestHeaders{
				RequestHeaders: &extprocv3.HttpHeaders{},
			},
			MetadataContext: &corev3.Metadata{
				FilterMetadata: map[string]*structpb.Struct{
					"envoy.lb.subset_hint": mustStruct(t, map[string]any{
						subsetKey: []any{"10.0.0.1:50051"},
					}),
				},
			},
		},
		{
			Request: &extprocv3.ProcessingRequest_RequestBody{
				RequestBody: &extprocv3.HttpBody{Body: []byte("large audio bytes that must not be parsed"), EndOfStream: true},
			},
		},
		{
			Request: &extprocv3.ProcessingRequest_ResponseHeaders{
				ResponseHeaders: &extprocv3.HttpHeaders{},
			},
		},
	}}

	if err := server.Process(stream); err != nil {
		t.Fatalf("Process: %v", err)
	}
	// FULL_DUPLEX_STREAMED: the data plane injects only what the processor
	// echoes back, so every body chunk must be mirrored verbatim.
	if len(stream.sent) != 3 {
		t.Fatalf("responses = %d, want 3", len(stream.sent))
	}
	if stream.sent[0].GetRequestHeaders() == nil {
		t.Fatal("first response is not a request-headers response")
	}
	echoed := stream.sent[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse()
	if echoed == nil {
		t.Fatal("body chunk not echoed as body_mutation.streamed_response")
	}
	if got := string(echoed.GetBody()); got != "large audio bytes that must not be parsed" {
		t.Fatalf("echoed body = %q", got)
	}
	if !echoed.GetEndOfStream() {
		t.Fatal("echoed chunk lost end_of_stream")
	}
	if stream.sent[2].GetResponseHeaders() == nil {
		t.Fatal("last response is not a response-headers response")
	}
	if n := picker.Inflight("10.0.0.1:50051"); n != 0 {
		t.Fatalf("inflight after stream = %d, want 0", n)
	}
}

func TestProcessReleasesWhenStreamEndsEarly(t *testing.T) {
	reg := registryWith(t, snap("10.0.0.1:50051", 0, 0, 0, 0, true, true))
	picker := NewPicker(reg, DefaultWeights(), 48)
	server := NewExtProcServer(picker, NewMetrics(), testLogger())

	stream := &fakeStream{ctx: context.Background(), requests: []*extprocv3.ProcessingRequest{{
		Request: &extprocv3.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extprocv3.HttpHeaders{},
		},
	}}}
	if err := server.Process(stream); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if n := picker.Inflight("10.0.0.1:50051"); n != 0 {
		t.Fatalf("inflight after early EOF = %d, want 0", n)
	}
}

func mustStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	st, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatalf("structpb.NewStruct: %v", err)
	}
	return st
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeStream struct {
	ctx      context.Context
	requests []*extprocv3.ProcessingRequest
	sent     []*extprocv3.ProcessingResponse
	idx      int
}

func (f *fakeStream) Context() context.Context     { return f.ctx }
func (f *fakeStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeStream) SetTrailer(metadata.MD)       {}
func (f *fakeStream) SendMsg(any) error            { return nil }
func (f *fakeStream) RecvMsg(any) error            { return nil }

func (f *fakeStream) Recv() (*extprocv3.ProcessingRequest, error) {
	if f.idx >= len(f.requests) {
		return nil, io.EOF
	}
	req := f.requests[f.idx]
	f.idx++
	return req, nil
}

func (f *fakeStream) Send(resp *extprocv3.ProcessingResponse) error {
	f.sent = append(f.sent, resp)
	return nil
}
