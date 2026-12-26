package figures

// All draws every picture, in the guides' order.
func All() []*Fig {
	return []*Fig{
		l1KeyBy(),
		l2Watermark(), l2Idle(),
		l3Sessions(), l3Lateness(),
		l4TTL(), l4LateStart(),
		l5Restore(), l5Field(), l5JobManager(),
		l6Twice(), l6TwoPhase(), l6Timeout(), l6Source(),
		l7Savepoint(), l7UID(),
		l8Interval(), l8RuleTime(),
		l9InFlight(), l9Order(),
		l10Changes(), l10Temporal(), l10Silent(),
		l11Upsert(), l11Commit(), l11OneReader(),
		l12Modes(), l12HA(),
		l13Backpressure(), l13Skew(), l13Barrier(),
		l14Incremental(), l14Recovery(),
		l15KeyGroups(), l15Adaptive(), l15NewPartitions(),
	}
}
