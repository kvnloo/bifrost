package bifrost

import "github.com/maximhq/bifrost/core/schemas"

// completeOnClientDisconnect decides, per attempt, whether the upstream call should outlive the client.
// The default policy costs one context read; the datasheet is consulted only for complete_if_billed.
func completeOnClientDisconnect(ctx *schemas.BifrostContext, policy *schemas.ClientDisconnectPolicy, provider schemas.ModelProvider, model string, req *schemas.BifrostRequest) bool {
	if req == nil {
		return false
	}
	if override, ok := ctx.Value(schemas.BifrostContextKeyClientDisconnectOverride).(schemas.ClientDisconnectMode); ok && override != "" {
		return override == schemas.ClientDisconnectComplete
	}
	if policy.IsDefault() {
		return false
	}
	stream := IsStreamRequestType(req.RequestType)
	mode := policy.Unary
	if stream {
		mode = policy.Stream
	}
	var caps *schemas.ModelCapabilities
	if mode == schemas.ClientDisconnectCompleteIfBilled {
		caps = schemas.CapabilitiesFor(provider, model)
	}
	return schemas.CompletesOnClientDisconnect(policy, caps, schemas.CancelBillingAPI(req.RequestType), stream, requestStoresResponse(req))
}

// requestStoresResponse reports whether the request asks the provider to keep its response.
// The Responses API stores by default; Chat Completions only when store is true.
func requestStoresResponse(req *schemas.BifrostRequest) bool {
	switch {
	case req.ResponsesRequest != nil:
		params := req.ResponsesRequest.Params
		return params == nil || params.Store == nil || *params.Store
	case req.ChatRequest != nil:
		params := req.ChatRequest.Params
		return params != nil && params.Store != nil && *params.Store
	}
	return false
}

// clientDisconnected reports whether the transport kept this call running after the client left.
func clientDisconnected(ctx *schemas.BifrostContext) bool {
	gone, _ := ctx.Value(schemas.BifrostContextKeyClientDisconnected).(bool)
	return gone
}
