module github.com/OraCache/oracache/cmd/oracache

go 1.27.3

require (
	github.com/OraCache/oracache v0.0.0
	github.com/OraCache/oracache/gen v0.0.0
	github.com/alecthomas/kong v1.6.1
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.11
)

require (
	golang.org/x/net v0.58.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
)

replace github.com/OraCache/oracache => ../..

replace github.com/OraCache/oracache/gen => ../../gen
