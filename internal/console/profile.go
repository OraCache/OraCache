package console

import (
	"net/http"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func convertProfile(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Shown string `json:"shown"`
		Data  []byte `json:"data"`
	}
	if !decode(w, r, &request) {
		return
	}
	var profile pb.Profile
	switch r.PathValue("direction") {
	case "encode":
		if err := protojson.Unmarshal([]byte(request.Shown), &profile); err != nil {
			fail(w, 400, "Value does not match gateway.v1.Profile")
			return
		}
		data, err := proto.Marshal(&profile)
		if err != nil {
			fail(w, 400, "Profile could not be encoded")
			return
		}
		respond(w, 200, map[string][]byte{"data": data})
	case "decode":
		if err := proto.Unmarshal(request.Data, &profile); err != nil {
			fail(w, 400, "Bytes do not match gateway.v1.Profile")
			return
		}
		data, err := (protojson.MarshalOptions{UseProtoNames: true, Indent: "  "}).Marshal(&profile)
		if err != nil {
			fail(w, 400, "Profile could not be decoded")
			return
		}
		respond(w, 200, map[string]string{"shown": string(data)})
	default:
		fail(w, 404, "Unknown Profile format operation")
	}
}
