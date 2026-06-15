package main

import (
	"errors"
	"fmt"
)

// ShardState represents the state of a shard.
type ShardState int

const (
	Unassigned ShardState = iota
	Initializing
	Restoring
	Started
)

func (s ShardState) String() string {
	switch s {
	case Unassigned:
		return "UNASSIGNED"
	case Initializing:
		return "INITIALIZING"
	case Restoring:
		return "RESTORING"
	case Started:
		return "STARTED"
	default:
		return "UNKNOWN"
	}
}

// ShardRouting represents the routing information for a shard.
type ShardRouting struct {
	ShardID int
	Primary bool
	State   ShardState
}

// IndexRoutingTable represents the routing table for an index.
type IndexRoutingTable struct {
	IndexName string
	Shards    map[int][]ShardRouting
}

// IndexMetadata represents metadata of an index.
type IndexMetadata struct {
	Name  string
	State string
}

// RestoreInProgress represents the metadata for active restores.
type RestoreInProgress struct {
	RestoringIndices map[string]bool
}

// ClusterState tracks the state of the cluster.
type ClusterState struct {
	Metadata          map[string]IndexMetadata
	RoutingTable      map[string]IndexRoutingTable
	RestoreInProgress RestoreInProgress
}

// NewClusterState creates a new ClusterState.
func NewClusterState() *ClusterState {
	return &ClusterState{
		Metadata:     make(map[string]IndexMetadata),
		RoutingTable: make(map[string]IndexRoutingTable),
		RestoreInProgress: RestoreInProgress{
			RestoringIndices: make(map[string]bool),
		},
	}
}

// RestoreService handles snapshot restore operations.
type RestoreService struct {
	ClusterState *ClusterState
}

// StartRestore initiates the restore process for an index.
func (rs *RestoreService) StartRestore(indexName string, numShards int, numReplicas int) {
	rs.ClusterState.Metadata[indexName] = IndexMetadata{Name: indexName, State: "OPEN"}
	rs.ClusterState.RestoreInProgress.RestoringIndices[indexName] = true

	routingTable := IndexRoutingTable{
		IndexName: indexName,
		Shards:    make(map[int][]ShardRouting),
	}

	for i := 0; i < numShards; i++ {
		shards := []ShardRouting{
			{ShardID: i, Primary: true, State: Restoring},
		}
		for r := 0; r < numReplicas; r++ {
			shards = append(shards, ShardRouting{ShardID: i, Primary: false, State: Unassigned})
		}
		routingTable.Shards[i] = shards
	}
	rs.ClusterState.RoutingTable[indexName] = routingTable
}

// CompletePrimaryRestore transitions a primary shard to STARTED.
func (rs *RestoreService) CompletePrimaryRestore(indexName string, shardID int) {
	rt, exists := rs.ClusterState.RoutingTable[indexName]
	if !exists {
		return
	}
	shards := rt.Shards[shardID]
	for i, shard := range shards {
		if shard.Primary && shard.State == Restoring {
			shards[i].State = Started
			for j, rep := range shards {
				if !rep.Primary && rep.State == Unassigned {
					shards[j].State = Initializing
				}
			}
		}
	}
	rt.Shards[shardID] = shards
	rs.ClusterState.RoutingTable[indexName] = rt

	allPrimariesRestored := true
	for _, shs := range rt.Shards {
		for _, sh := range shs {
			if sh.Primary && sh.State != Started {
				allPrimariesRestored = false
				break
			}
		}
	}

	if allPrimariesRestored {
		delete(rs.ClusterState.RestoreInProgress.RestoringIndices, indexName)
	}
}

// CompleteReplicaInitialization transitions a replica shard to STARTED.
func (rs *RestoreService) CompleteReplicaInitialization(indexName string, shardID int, replicaIndex int) {
	rt, exists := rs.ClusterState.RoutingTable[indexName]
	if !exists {
		return
	}
	shards := rt.Shards[shardID]
	replicaCount := 0
	for i, shard := range shards {
		if !shard.Primary {
			if replicaCount == replicaIndex && shard.State == Initializing {
				shards[i].State = Started
				break
			}
			replicaCount++
		}
	}
	rt.Shards[shardID] = shards
	rs.ClusterState.RoutingTable[indexName] = rt
}

// SearchOptions defines options for search execution.
type SearchOptions struct {
	IgnoreUnavailable bool
}

// TransportSearchAction handles search requests.
type TransportSearchAction struct {
	ClusterState *ClusterState
}

// ExecuteSearch executes a search query against target indices.
func (tsa *TransportSearchAction) ExecuteSearch(indices []string, options SearchOptions) error {
	for _, index := range indices {
		_, exists := tsa.ClusterState.Metadata[index]
		if !exists {
			if options.IgnoreUnavailable {
				continue
			}
			return fmt.Errorf("index [%s] missing", index)
		}

		if tsa.ClusterState.RestoreInProgress.RestoringIndices[index] {
			if options.IgnoreUnavailable {
				continue
			}
			return fmt.Errorf("ClusterBlockException: index [%s] is currently restoring from a snapshot and cannot be searched", index)
		}

		rt, exists := tsa.ClusterState.RoutingTable[index]
		if !exists {
			return fmt.Errorf("no routing table for index [%s]", index)
		}

		for shardID, shards := range rt.Shards {
			hasActiveShard := false
			for _, shard := range shards {
				if shard.State == Started {
					hasActiveShard = true
					break
				}
			}
			if !hasActiveShard {
				return fmt.Errorf("no active shards available for index [%s] shard [%d]", index, shardID)
			}
		}
	}
	return nil
}

func main() {
	fmt.Println("Initializing Elasticsearch Snapshot Restore Simulation...")

	state := NewClusterState()
	restoreService := &RestoreService{ClusterState: state}
	searchAction := &TransportSearchAction{ClusterState: state}

	state.Metadata["healthy-index"] = IndexMetadata{Name: "healthy-index", State: "OPEN"}
	state.RoutingTable["healthy-index"] = IndexRoutingTable{
		IndexName: "healthy-index",
		Shards: map[int][]ShardRouting{
			0: {
				{ShardID: 0, Primary: true, State: Started},
				{ShardID: 0, Primary: false, State: Started},
			},
		},
	}

	fmt.Println("\n--- Starting restore for 'restoring-index' ---")
	restoreService.StartRestore("restoring-index", 2, 1)

	fmt.Println("Testing search on restoring index...")
	err := searchAction.ExecuteSearch([]string{"restoring-index"}, SearchOptions{IgnoreUnavailable: false})
	if err != nil {
		fmt.Printf("Expected failure: %v\n", err)
	} else {
		fmt.Println("ERROR: Search on restoring index succeeded but should have failed!")
	}

	fmt.Println("Testing search on multiple indices (healthy + restoring)...")
	err = searchAction.ExecuteSearch([]string{"healthy-index", "restoring-index"}, SearchOptions{IgnoreUnavailable: false})
	if err != nil {
		fmt.Printf("Expected failure: %v\n", err)
	} else {
		fmt.Println("ERROR: Multi-index search succeeded but should have failed!")
	}

	fmt.Println("Testing search on multiple indices with ignore_unavailable=true...")
	err = searchAction.ExecuteSearch([]string{"healthy-index", "restoring-index"}, SearchOptions{IgnoreUnavailable: true})
	if err == nil {
		fmt.Println("Success: Multi-index search with ignore_unavailable=true succeeded (restoring index was ignored)!")
	} else {
		fmt.Printf("ERROR: Multi-index search with ignore_unavailable failed: %v\n", err)
	}

	fmt.Println("\n--- Completing primary shard restores for 'restoring-index' ---")
	restoreService.CompletePrimaryRestore("restoring-index", 0)
	restoreService.CompletePrimaryRestore("restoring-index", 1)

	fmt.Println("Testing search on restored index after primary shards are active...")
	err = searchAction.ExecuteSearch([]string{"restoring-index"}, SearchOptions{IgnoreUnavailable: false})
	if err == nil {
		fmt.Println("Success: Search on restored index succeeded!")
	} else {
		fmt.Printf("ERROR: Search failed: %v\n", err)
	}

	fmt.Println("Completing replica shard initialization...")
	restoreService.CompleteReplicaInitialization("restoring-index", 0, 0)
	restoreService.CompleteReplicaInitialization("restoring-index", 1, 0)

	fmt.Println("\nSimulation completed successfully.")
}