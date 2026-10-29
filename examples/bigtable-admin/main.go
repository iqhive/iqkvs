// Command bigtable-admin provisions a table the way driver/bigtable expects to
// find it, and then opens the driver on it.
//
// The driver creates nothing: construction opens a table that exists and
// fails on one that does not, because a typo in a table name should be an
// error at startup rather than a new, empty table. Provisioning is this
// program's job, and it is a separate program because it needs the admin API
// and an admin's credentials, which a service reading and writing keys should
// not hold. It closes its admin client before it opens the store.
//
// With no flags it starts bttest, the in-memory Bigtable the client library
// ships, and provisions a table there, which is how the examples' own test
// runs it. With -project, -instance and -table it provisions a real table with
// the credentials the environment supplies.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/iqhive/iqkvs/driver/bigtable"
)

func main() {
	project := flag.String("project", "", "the project; empty starts an in-memory server")
	instance := flag.String("instance", "", "the instance")
	table := flag.String("table", "iqkvs-example", "the table")
	flag.Parse()
	if err := run(context.Background(), *project, *instance, *table); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, project, instance, table string) error {
	var opts []option.ClientOption
	cfg := bigtable.Config{Project: project, Instance: instance, Table: table}
	if project == "" {
		srv, err := bttest.NewServer("localhost:0")
		if err != nil {
			return err
		}
		defer srv.Close()
		conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		opts = append(opts, option.WithGRPCConn(conn))
		cfg.Project, cfg.Instance, cfg.Emulator = "example", "example", srv.Addr
	}

	if err := provision(ctx, cfg.Project, cfg.Instance, cfg.Table, opts...); err != nil {
		return fmt.Errorf("provisioning: %w", err)
	}

	store, err := bigtable.Open(ctx, cfg)
	if err != nil {
		return fmt.Errorf("opening the store: %w", err)
	}
	defer store.Close()
	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		return err
	}
	v, _, err := store.Get(ctx, "greeting")
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "provisioned %s and read back %q\n", cfg.Table, v)
	return nil
}

// provision creates the table and the family the driver's default layout
// uses, if they are not there, and gives the family a policy that keeps one
// version of a cell. The driver deletes older cells when it writes, so the
// policy only matters to other writers, such as the incumbent, which did not.
func provision(ctx context.Context, project, instance, table string, opts ...option.ClientOption) (err error) {
	admin, err := bt.NewAdminClient(ctx, project, instance, opts...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, admin.Close()) }()

	tables, err := admin.Tables(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(tables, table) {
		if err := admin.CreateTable(ctx, table); err != nil {
			return err
		}
	}
	info, err := admin.TableInfo(ctx, table)
	if err != nil {
		return err
	}
	if !slices.Contains(info.Families, bigtable.DefaultFamily) {
		if err := admin.CreateColumnFamily(ctx, table, bigtable.DefaultFamily); err != nil {
			return err
		}
	}
	return admin.SetGCPolicy(ctx, table, bigtable.DefaultFamily, bt.MaxVersionsPolicy(1))
}
