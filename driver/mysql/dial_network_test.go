package mysql

import (
	"context"
	"database/sql/driver"
	gomysql "github.com/go-sql-driver/mysql"
	"net"
	"strconv"
	"sync/atomic"
)

var testDialSequence atomic.Uint64

// testDialConnector isolates each test connection in a registered network,
// removed when connection establishment ends. Concurrent attempts neither
// collide nor retain a registry callback after the handshake.
type testDialConnector struct {
	config *gomysql.Config
	dial   func() net.Conn
}

func newTestDialConnector(config *gomysql.Config, dial func() net.Conn) (driver.Connector, error) {
	if _, err := gomysql.NewConnector(config.Clone()); err != nil {
		return nil, err
	}
	return &testDialConnector{config: config.Clone(), dial: dial}, nil
}
func (c *testDialConnector) Connect(ctx context.Context) (driver.Conn, error) {
	network := "iqkvs-test-" + strconv.FormatUint(testDialSequence.Add(1), 10)
	gomysql.RegisterDialContext(network, func(context.Context, string) (net.Conn, error) { return c.dial(), nil })
	defer gomysql.DeregisterDialContext(network)
	config := c.config.Clone()
	config.Net = network
	connector, err := gomysql.NewConnector(config)
	if err != nil {
		return nil, err
	}
	return connector.Connect(ctx)
}
func (*testDialConnector) Driver() driver.Driver { return &gomysql.MySQLDriver{} }
