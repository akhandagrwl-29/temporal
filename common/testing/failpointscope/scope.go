package failpointscope

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
)

// The names of the dimensions in the scope of a rule.
const (
	NamespaceIDName   = "namespaceID"
	RemoteClusterName = "remoteCluster"
	RPCMethodName     = "rpcMethod"
)

// NamespaceID is the ID of the namespace a call site reports for an execution.
var NamespaceID = failpoint.NewDimension(NamespaceIDName)

// RemoteCluster identifies the remote cluster by name.
var RemoteCluster = failpoint.NewDimension(RemoteClusterName)

// RPCMethod identifies a full gRPC method or an HTTP method and escaped path.
var RPCMethod = failpoint.NewDimension(RPCMethodName)

// RuleDimensions are the dimensions a failpoint rule's scope can name.
// Use scope: {namespaceID: <id>} to limit a rule to that namespace.
var RuleDimensions = map[string]failpoint.Dimension{
	NamespaceIDName:   NamespaceID,
	RemoteClusterName: RemoteCluster,
	RPCMethodName:     RPCMethod,
}

// NamespaceScope reports the namespace ID of an execution. An empty ID yields an empty scope.
func NamespaceScope(id namespace.ID) failpoint.Scope {
	if id == "" {
		return nil
	}
	return failpoint.Scope{NamespaceID.Is(id)}
}
