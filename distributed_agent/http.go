package distributed_agent

import (
	"context"
	"net/http"

	"k8s-mqtt-agent/pkg/protocol"
)

func newHTTPServer(addr string, submit func(context.Context, protocol.TaskCFP) (*protocol.TaskResult, error)) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc(protocol.EndpointSubmit, protocol.NewSubmitHTTPHandler(submit))
	return &http.Server{
		Addr:    addr,
		Handler: mux,
	}
}
