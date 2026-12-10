package queue

import (
	"testing"
	"time"
)

func TestPgBossMaintenanceCapacityIsBoundedAndKeepsUpWithAcceptancePeak(t *testing.T) {
	if pgBossMaintenanceInterval != time.Minute {
		t.Fatalf("maintenance interval = %s, want 1m", pgBossMaintenanceInterval)
	}
	if pgBossMaintenanceBatchSize != 4096 {
		t.Fatalf("maintenance batch = %d, want 4096", pgBossMaintenanceBatchSize)
	}

	// The full acceptance profile uses a 32 tx/s 100% point and a 125%
	// overload stage. Seventy percent of those deletes target the hot tenant.
	// Retention maintenance must keep up with that worst per-database arrival
	// rate or a successful soak can still leave an unbounded completed-job tail.
	const acceptancePeakRPS = 32.0
	worstHotJobsPerInterval := acceptancePeakRPS * 1.25 * 0.70 * pgBossMaintenanceInterval.Seconds()
	if float64(pgBossMaintenanceBatchSize) < worstHotJobsPerInterval*2 {
		t.Fatalf("maintenance capacity %d is below 2x hot acceptance arrivals %.0f",
			pgBossMaintenanceBatchSize, worstHotJobsPerInterval)
	}
}
