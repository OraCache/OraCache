Feature: OraCache survives isolated component failures within its published guarantees

  @TestChaosLeaderLoss @pr
  Scenario: A surviving voter takes over after the master leader is killed
    Given a replicated key has been acknowledged by the current leader
    When that leader process exits
    Then a surviving replica routes new operations without losing an acknowledged write

  @TestChaosQuorumLoss @pr
  Scenario: A minority cannot serve strict reads or acknowledge writes
    Given three voters and a healthy gateway
    When both followers are paused and subsequently resumed
    Then strict reads and writes fail without quorum and recover with the client journal intact

  @TestChaosControlPlaneLoss @pr
  Scenario: A running gateway keeps its last topology during a CP pause
    Given the gateway holds a valid routing view and CP refresh metrics
    When CP is paused and resumed
    Then refresh failures do not stop the cache and successful refreshes resume

  @TestChaosRegionPause @pr
  Scenario: The replica region serves the last delivered cohort during a source pause
    Given both regions have received the control cohort
    When every source replica is paused and then resumed
    Then the replica keeps its delivered values and the cluster reconciles after resumption

  @TestChaosReplicationVersions @pr
  Scenario: Retention trims and explicit revision deletes survive an outbox backlog
    Given a receiver holds an older key and the source can emit immutable mutations
    When four versions are put during an outage and revisions and a key are removed
    Then only retained versions remain in both regions and an old delivery is deduplicated

  @TestChaosIndependentSlaveRecovery @pr
  Scenario: Replication positions are independent across replica regions
    Given at least three regions with acknowledged seed data and a drained outbox
    When all storage processes in each of two receivers are paused at different times and resumed in reverse order
    Then reachable regions keep advancing and each restored region catches up independently

  @TestChaosGatewayRestart @pr
  Scenario: The restarted gateway learns the current leader, not the old cached route
    Given two gateways connected to the same Raft group
    When one gateway crashes and the leader changes before the gateway restarts
    Then the other gateway serves traffic and a client can use the restarted gateway

  @TestChaosFollowerLoss
  Scenario: A group keeps quorum after one follower is killed
    Given a confirmed baseline in a three-voter group
    When one follower is killed
    Then gateway operations and journal reconciliation still succeed

  @TestChaosPartitionIsolation
  Scenario: Losing one local shard does not break another
    Given two independent Raft groups behind the same gateway
    When successive failures remove quorum and then every voter in one group
    Then the unaffected group continues strict reads and writes

  @TestChaosRaftLeaderNetworkIsolation
  Scenario: A live isolated Raft leader cannot create a split brain
    Given three voters have an independent cluster-only Raft network and confirmed data
    When the old leader loses only that network while clients can still reach it
    Then a new term serves the majority, the minority cannot confirm writes, and the old leader catches up after healing

  @TestChaosMembershipAndCPRestart
  Scenario: A learner replaces an unavailable voter and the CP process restarts
    Given confirmed client writes and a healthy three-voter group
    When a follower dies, a learner is added and promoted, its predecessor is removed, and CP exits
    Then the gateway serves on cached routes, CP loads the new membership before heartbeats, and fresh heartbeats restore routing

  @TestChaosCPDiskExhaustion
  Scenario: A full CP volume blocks checkpoint writes without stopping cache traffic
    Given an isolated bounded CP state volume and a previously published topology
    When the volume reaches ENOSPC and membership changes
    Then discovery reports the persistence failure, live routing still serves, and freeing the volume restores durable discovery

  @TestChaosStorageMemoryBudget
  Scenario: A bounded Store evicts by recency, not by process death
    Given all replicas have a fixed Store budget inside bounded containers
    When the oldest hot key is touched and new writes exceed the budget
    Then the cold key is evicted while the touched and newer keys remain readable

  @TestChaosStorageContainerOOM
  Scenario: A cgroup OOM of one follower does not remove quorum
    Given a three-voter fixture with independently acknowledged values
    When a dedicated follower reaches its container memory limit
    Then a cgroup OOM kill is confirmed and both operations and reconciliation succeed on the remaining quorum

  @TestChaosRegionPauseLag
  Scenario: Source pause preserves the distinction between delivered and queued writes
    Given the replica has a delivered cohort but the source still has pending entries
    When the source is paused and resumed
    Then the replica serves only delivered values while isolated and reconciles the full journal afterward

  @TestChaosRegionKill
  Scenario: Complete in-memory master loss preserves reads of already delivered data
    Given the source has replicated the complete acknowledged cohort
    When all source processes are killed
    Then replica reads remain available and no unsupported master rebuild is attempted

  @TestChaosRegionKillLag
  Scenario: Complete master loss measures the exposure of undelivered data
    Given a delivered cohort and another cohort acknowledged only in the source region
    When every source replica is killed
    Then delivered values remain readable while missing values are attributed to the undelivered cohort

  @TestChaosReplicationUpstream
  Scenario: Delayed replication requests build a recoverable outbox
    Given both regions have an acknowledged control cohort
    When Toxiproxy adds upstream latency
    Then master writes succeed and replica reconciliation reflects the inserted latency

  @TestChaosReplicationDownstream
  Scenario: A timed-out acknowledgement does not prevent idempotent retry
    Given a replica can apply requests while replies are delayed
    When a reply exceeds the sender deadline
    Then the replica already has the value and the source processes a retry without another mutation

  @TestChaosReplicationDisconnect
  Scenario: Replication drains after all routes to a replica reconnect
    Given the replica has the control cohort
    When all three replication routes are blocked and later enabled
    Then writes accumulate in the source outbox and the replica reconciles every confirmed key

  @TestChaosReplicationLeaderChange
  Scenario: Replication continues when leaders change in both regions
    Given the proxy path is delayed and the source has pending writes
    When both old leaders are killed
    Then new regional leaders drain the backlog and every confirmed key is present

  @TestChaosReplicationBandwidth
  Scenario: A bandwidth limit affects only the targeted receiver
    Given healthy independent replication in three or more regions
    When all routes to one receiver are throttled below the capacity needed for its writes
    Then only that receiver accumulates a backlog and it catches up after the rate limit is removed

  @TestChaosReplicationPacketLoss
  Scenario: Actual packet loss on a receiver's isolated link is recoverable
    Given several regions replicate over separate project-private proxy links
    When tc netem drops packets on one receiver's proxy-to-sender interfaces
    Then drop counters rise while other receivers advance and restoring the links drains the backlog

  @TestChaosOutboxOverflowRecovery
  Scenario: A receiver past outbox retention installs a snapshot and resumes streaming
    Given one receiver has a value that the master will delete
    When its outage exceeds the outbox limit while the healthy regions keep acknowledging writes
    Then it cannot serve stale local reads and after repair it observes both the snapshot and later writes

  @TestChaosDBNotificationLoss
  Scenario: A lost database notification can leave a stale application cache
    Given PostgreSQL is the independent source of truth
    When one notification is dropped and another is delivered
    Then only the profile with a delivered notification becomes fresh in the reference application

  @TestChaosDBNotificationDelay
  Scenario: Releasing a delayed notification restores cache freshness
    Given both cache regions hold old but consistent profile data
    When a committed notification is held and then delivered
    Then both regions become fresh against PostgreSQL without treating a cache miss as an RPC error

  @TestChaosDBNotificationDuplicateReorder
  Scenario: Out-of-order duplicate invalidations do not resurrect stale profile data
    Given two committed changes to the same PostgreSQL profile and an older cached value
    When the newer event, then the older event, then a duplicate are delivered
    Then the reference subscriber invalidates by key and each refill reads the latest PostgreSQL value
