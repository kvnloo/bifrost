package bifrost

import (
	"context"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
)

func ptrBool(b bool) *bool { return &b }

func TestCompleteOnClientDisconnect(t *testing.T) {
	full := schemas.CancelBillingFull
	lookups := 0
	schemas.SetCapabilityResolver(func(p schemas.ModelProvider, m string) *schemas.ModelCapabilities {
		lookups++
		if p == schemas.Vertex && m == "claude-haiku-4-5" {
			return &schemas.ModelCapabilities{CancelBilling: map[string]schemas.CancelBilling{schemas.CancelBillingDefaultAPI: {Unary: &full}}}
		}
		return nil
	})
	t.Cleanup(func() { schemas.SetCapabilityResolver(nil) })

	chat := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{}}
	chatStream := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionStreamRequest, ChatRequest: &schemas.BifrostChatRequest{}}
	ifBilled := &schemas.ClientDisconnectPolicy{Unary: schemas.ClientDisconnectCompleteIfBilled}
	newCtx := func() *schemas.BifrostContext {
		return schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	}

	t.Run("default policy never consults the datasheet", func(t *testing.T) {
		lookups = 0
		if completeOnClientDisconnect(newCtx(), nil, schemas.Vertex, "claude-haiku-4-5", chat) {
			t.Fatal("nil policy must cancel")
		}
		if lookups != 0 {
			t.Fatalf("datasheet consulted %d times for the default policy", lookups)
		}
	})
	t.Run("complete_if_billed follows the datasheet", func(t *testing.T) {
		if !completeOnClientDisconnect(newCtx(), ifBilled, schemas.Vertex, "claude-haiku-4-5", chat) {
			t.Fatal("full billing must keep the call running")
		}
		if completeOnClientDisconnect(newCtx(), ifBilled, schemas.Anthropic, "claude-haiku-4-5", chat) {
			t.Fatal("unknown billing must cancel")
		}
	})
	t.Run("stream requests use the stream mode", func(t *testing.T) {
		if completeOnClientDisconnect(newCtx(), ifBilled, schemas.Vertex, "claude-haiku-4-5", chatStream) {
			t.Fatal("stream mode is cancel, so the stream must cancel")
		}
	})
	t.Run("per-request override wins", func(t *testing.T) {
		ctx := newCtx()
		ctx.SetValue(schemas.BifrostContextKeyClientDisconnectOverride, schemas.ClientDisconnectComplete)
		if !completeOnClientDisconnect(ctx, nil, schemas.OpenAI, "gpt-4o", chat) {
			t.Fatal("override complete must keep the call running under the default policy")
		}
		ctx = newCtx()
		ctx.SetValue(schemas.BifrostContextKeyClientDisconnectOverride, schemas.ClientDisconnectCancel)
		if completeOnClientDisconnect(ctx, ifBilled, schemas.Vertex, "claude-haiku-4-5", chat) {
			t.Fatal("override cancel must win over a full-billing datasheet row")
		}
	})
}

func TestRequestStoresResponse(t *testing.T) {
	cases := []struct {
		name string
		req  *schemas.BifrostRequest
		want bool
	}{
		{"responses without params stores", &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{}}, true},
		{"responses with store unset stores", &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{}}}, true},
		{"responses with store false does not", &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{Store: ptrBool(false)}}}, false},
		{"chat without store does not", &schemas.BifrostRequest{ChatRequest: &schemas.BifrostChatRequest{}}, false},
		{"chat with store true does", &schemas.BifrostRequest{ChatRequest: &schemas.BifrostChatRequest{Params: &schemas.ChatParameters{Store: ptrBool(true)}}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := requestStoresResponse(tc.req); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
