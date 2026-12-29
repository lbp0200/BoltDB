package cluster

// migrateSlotCommitPhaseForTest 供同包回归测试直接触发 Phase 2 提交实现。
func migrateSlotCommitPhaseForTest(
	c *Cluster,
	mc *migrateConn,
	journal *migrationJournal,
	slot uint32,
	targetNodeID string,
) error {
	return c.migrateSlotCommitPhase(mc, journal, slot, targetNodeID)
}
