module github.com/anaregdesign/hitch/gateway

go 1.26.11

require (
	connectrpc.com/connect v1.21.1
	github.com/anaregdesign/hitch/pb v0.12.0
	github.com/anaregdesign/hitch/sdk v0.0.0
)

require google.golang.org/protobuf v1.36.12

replace github.com/anaregdesign/hitch/sdk => ../sdk
