package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"time"
)

// The lease/batch decision campaigns follow their source benchmarks. This
// registration delivers the complete raw-versus-adapter obligation first.
const etcdOverheadPkg = "./bench/drivers/etcd"

func etcdClusterServices() []string     { return []string{"etcdc1", "etcdc2", "etcdc3"} }
func etcdOverheadCellsPerTopology() int { return 2 * harness.RemoteCellCount(1, 1) }
func etcdOverheadCells() int            { return 2 * etcdOverheadCellsPerTopology() }
func registerEtcd() {
	register(Suite{Name: "etcdoverhead", Description: "Serial standalone and cluster etcd raw-client versus adapter overhead", Package: etcdOverheadPkg, Match: "^BenchmarkEtcdOverhead$/^driver=etcd$/^topology=/^op=/^keys=/^val=/^p=1$", BenchTime: harness.BenchTime, Count: harness.Count, Cells: etcdOverheadCells(), Shapes: []Shape{{Cells: etcdOverheadCellsPerTopology(), Setups: 1, Setup: 700 * time.Millisecond}, {Cells: etcdOverheadCellsPerTopology(), Setups: 1, Setup: 1300 * time.Millisecond}}, Backend: "etcd36", Dials: etcdClusterServices()})
}
