package database

import (
	"strings"
	"testing"
)

func TestValidateBootstrapSourceFailsClosed(t *testing.T) {
	native := MigrationSource{Kind: MigrationSourceNative, Fingerprint: "sha256:abc"}
	if err := validateBootstrapSource(native, BootstrapPolicy{}); err == nil || !strings.Contains(err.Error(), "in-place migration") {
		t.Fatalf("native source without policy = %v", err)
	}
	unknown := MigrationSource{Kind: MigrationSourceUnknown, Fingerprint: "sha256:def"}
	if err := validateBootstrapSource(unknown, BootstrapPolicy{}); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("unknown source = %v", err)
	}

	policy := BootstrapPolicy{
		ExpectedSourceFingerprint:   native.Fingerprint,
		BackupReference:             "snapshot-123",
		AcknowledgeNoBinaryRollback: true,
		RequireExactSource:          true,
	}
	if err := validateBootstrapSource(native, policy); err == nil || !strings.Contains(err.Error(), "in-place migration") {
		t.Fatalf("exact native policy was not refused = %v", err)
	}
	goOwnedExact := MigrationSource{Kind: MigrationSourceGo, Fingerprint: "sha256:go-v10", GoVersion: previousBootstrapVersion, GoStatus: "COMPLETED", GoOwnershipProven: true}
	policy.ExpectedSourceFingerprint = "sha256:different"
	if err := validateBootstrapSource(goOwnedExact, policy); err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
		t.Fatalf("mismatched Go fingerprint = %v", err)
	}
	policy.ExpectedSourceFingerprint = goOwnedExact.Fingerprint
	policy.BackupReference = ""
	if err := validateBootstrapSource(goOwnedExact, policy); err == nil || !strings.Contains(err.Error(), "BACKUP_REFERENCE") {
		t.Fatalf("missing backup = %v", err)
	}
	policy.BackupReference = "snapshot-123"
	policy.AcknowledgeNoBinaryRollback = false
	if err := validateBootstrapSource(goOwnedExact, policy); err == nil || !strings.Contains(err.Error(), "NO_BINARY_ROLLBACK") {
		t.Fatalf("missing rollback acknowledgement = %v", err)
	}

	goOwned := MigrationSource{Kind: MigrationSourceGo, Fingerprint: "sha256:go-v10", GoVersion: previousBootstrapVersion, GoStatus: "COMPLETED", GoOwnershipProven: true}
	recoveryPolicy := BootstrapPolicy{RequireRecoveryPoint: true}
	if err := validateBootstrapSource(goOwned, recoveryPolicy); err == nil || !strings.Contains(err.Error(), "BACKUP_REFERENCE") {
		t.Fatalf("Go upgrade without recovery point = %v", err)
	}
	recoveryPolicy.BackupReference = "fleet-backup-manifest-7"
	recoveryPolicy.AcknowledgeNoBinaryRollback = true
	if err := validateBootstrapSource(goOwned, recoveryPolicy); err != nil {
		t.Fatalf("Go upgrade with recovery point = %v", err)
	}
	unsupported := goOwned
	unsupported.GoVersion = "go-storage-bootstrap-v9"
	if err := validateBootstrapSource(unsupported, BootstrapPolicy{}); err == nil || !strings.Contains(err.Error(), "only upgrades") {
		t.Fatalf("non-adjacent Go upgrade = %v, want refusal", err)
	}
	if err := validateBootstrapSource(MigrationSource{Kind: MigrationSourceEmpty}, recoveryPolicy); err != nil {
		t.Fatalf("fresh database required recovery point: %v", err)
	}
	if err := validateBootstrapSource(MigrationSource{Kind: MigrationSourceGo, Fingerprint: "sha256:look-alike"}, BootstrapPolicy{}); err == nil || !strings.Contains(err.Error(), "ownership audit") {
		t.Fatalf("unproven Go-like source = %v", err)
	}
}

func TestFingerprintsEqual(t *testing.T) {
	if !fingerprintsEqual(" SHA256:ABC ", "sha256:abc") {
		t.Fatal("fingerprint normalization failed")
	}
	if fingerprintsEqual("sha256:abc", "sha256:abd") || fingerprintsEqual("short", "longer") {
		t.Fatal("different fingerprints compared equal")
	}
}

func TestMigrationAuditSourceValid(t *testing.T) {
	tests := []struct {
		name          string
		target        string
		sourceKind    string
		sourceVersion string
		want          bool
	}{
		{name: "fresh", target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceEmpty), want: true},
		{name: "adjacent", target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceGo), sourceVersion: previousBootstrapVersion, want: true},
		{name: "wrong kind", target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceNative), sourceVersion: previousBootstrapVersion},
		{name: "fresh with source", target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceEmpty), sourceVersion: previousBootstrapVersion},
		{name: "non adjacent", target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceGo), sourceVersion: "go-storage-bootstrap-v9"},
		{name: "non canonical target", target: "go-storage-bootstrap-v011", sourceKind: string(MigrationSourceGo), sourceVersion: previousBootstrapVersion},
		{name: "foreign target", target: "foreign-v11", sourceKind: string(MigrationSourceEmpty)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := migrationAuditSourceValid(test.target, test.sourceKind, test.sourceVersion); got != test.want {
				t.Fatalf("migrationAuditSourceValid(%q,%q,%q) = %t, want %t", test.target, test.sourceKind, test.sourceVersion, got, test.want)
			}
		})
	}
}

func TestMigrationRepairAuditSourceValid(t *testing.T) {
	if !migrationRepairAuditSourceValid(CurrentBootstrapVersion, string(MigrationSourceGo), CurrentBootstrapVersion) {
		t.Fatal("current Go self-edge was not recognized as a repair candidate")
	}
	for _, test := range []struct {
		target        string
		sourceKind    string
		sourceVersion string
	}{
		{target: previousBootstrapVersion, sourceKind: string(MigrationSourceGo), sourceVersion: previousBootstrapVersion},
		{target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceEmpty)},
		{target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceGo), sourceVersion: previousBootstrapVersion},
		{target: CurrentBootstrapVersion, sourceKind: string(MigrationSourceGo), sourceVersion: "go-storage-bootstrap-v99"},
	} {
		if migrationRepairAuditSourceValid(test.target, test.sourceKind, test.sourceVersion) {
			t.Fatalf("unexpected repair edge target=%q kind=%q source=%q", test.target, test.sourceKind, test.sourceVersion)
		}
	}
}
