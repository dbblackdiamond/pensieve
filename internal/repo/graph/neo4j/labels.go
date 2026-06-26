package neo4j

import (
	"fmt"

	"github.com/dbblackdiamond/pensieve/internal/graph"
)

// Cypher cannot bind a node label or relationship type as a parameter, so they must
// be interpolated into the query string. To keep that injection-safe, every label and
// edge type is validated against the CLOSED allow-list of graph.NodeLabel /
// graph.EdgeType constants before interpolation — a value outside the set is an error,
// never passed through. The values originate from Go constants (graphd's build*), not
// caller input, so this is defense-in-depth.

// allLabels is the closed set of semantic node labels Upsert accepts (added to each
// node alongside the shared :GraphNode base label).
var allLabels = []graph.NodeLabel{
	graph.LabelEntity,
	graph.LabelClaim,
	graph.LabelDecision,
	graph.LabelEpisode,
	graph.LabelTimelineRecord,
}

var labelSet = func() map[graph.NodeLabel]bool {
	m := make(map[graph.NodeLabel]bool, len(allLabels))
	for _, l := range allLabels {
		m[l] = true
	}
	return m
}()

var edgeTypeSet = func() map[graph.EdgeType]bool {
	all := []graph.EdgeType{
		graph.EdgeMentions, graph.EdgeSupersedes, graph.EdgeRevises, graph.EdgeContinues,
		graph.EdgeBackReference, graph.EdgeCauses, graph.EdgeDependsOn,
	}
	m := make(map[graph.EdgeType]bool, len(all))
	for _, e := range all {
		m[e] = true
	}
	return m
}()

// validLabel returns the label string if it is in the allow-list, else an error.
func validLabel(l graph.NodeLabel) (string, error) {
	if !labelSet[l] {
		return "", fmt.Errorf("neo4j: unknown node label %q (not in allow-list)", l)
	}
	return string(l), nil
}

// validEdgeType returns the edge-type string if it is in the allow-list, else an error.
func validEdgeType(e graph.EdgeType) (string, error) {
	if !edgeTypeSet[e] {
		return "", fmt.Errorf("neo4j: unknown edge type %q (not in allow-list)", e)
	}
	return string(e), nil
}
