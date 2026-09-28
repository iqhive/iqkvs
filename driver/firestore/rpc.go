package firestore

import (
	"context"
	"errors"
	"io"
	"maps"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// noRetry turns the generated client's retries off for one call.
//
// The generated client retries Commit on Unavailable and ResourceExhausted,
// BatchWrite on those and Aborted, and every streaming read, BeginTransaction
// and Rollback on their own lists. A retried Create whose first attempt landed
// answers AlreadyExists, a retried compare-and-swap answers FailedPrecondition,
// and a retried transactional commit answers Aborted, which reruns the
// transaction's function over work already committed. Every call this driver
// makes carries this option, so every retry is the caller's decision.
//
//nolint:gochecknoglobals // read and never written; one option every call carries
var noRetry = gax.WithRetry(func() gax.Retryer { return nil })

// resourcePrefixHeader is the routing header the library's high-level client
// adds to every call, beside the request-params header the generated client
// adds itself. Neither carries a key.
const resourcePrefixHeader = "google-cloud-resource-prefix"

// emulatorCreds is the credential an emulator connection sends, which the
// emulator reads as its owner and so skips security rules. It is the one the
// client library's own emulator path sends, and it is accepted over a
// connection without transport security only because that is all an emulator
// has.
type emulatorCreds struct{}

// GetRequestMetadata returns the owner credential.
func (emulatorCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer owner"}, nil
}

// RequireTransportSecurity says the credential may cross a connection without
// transport security, which an emulator connection is.
func (emulatorCreds) RequireTransportSecurity() bool { return false }

// outgoing adds the routing header to a call's context.
func (s *Store) outgoing(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, resourcePrefixHeader, s.database)
}

// readAt selects what a read observes: a transaction, a read time, or the
// latest data when both are empty.
type readAt struct {
	txn      []byte
	readTime *timestamppb.Timestamp
}

// lookup reads documents by name with BatchGetDocuments, which reports a
// missing document as missing in its result rather than as an error.
func (s *Store) lookup(ctx context.Context, names, mask []string, at readAt) (map[string]*pb.Document, error) {
	req := &pb.BatchGetDocumentsRequest{Database: s.database, Documents: names}
	if mask != nil {
		req.Mask = &pb.DocumentMask{FieldPaths: mask}
	}
	switch {
	case at.txn != nil:
		req.ConsistencySelector = &pb.BatchGetDocumentsRequest_Transaction{Transaction: at.txn}
	case at.readTime != nil:
		req.ConsistencySelector = &pb.BatchGetDocumentsRequest_ReadTime{ReadTime: at.readTime}
	}
	ctx, cancel := context.WithCancel(s.outgoing(ctx))
	defer cancel()
	stream, err := s.client.BatchGetDocuments(ctx, req, noRetry)
	if err != nil {
		return nil, err
	}
	found := make(map[string]*pb.Document, len(names))
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return found, nil
		}
		if err != nil {
			return nil, err
		}
		if d := resp.GetFound(); d != nil {
			found[d.GetName()] = d
		}
	}
}

// commit sends writes as one atomic commit, in a transaction when txn is set.
func (s *Store) commit(ctx context.Context, writes []*pb.Write, txn []byte) (*pb.CommitResponse, error) {
	return s.client.Commit(s.outgoing(ctx), s.commitRequest(writes, txn), noRetry)
}

func (s *Store) commitRequest(writes []*pb.Write, txn []byte) *pb.CommitRequest {
	return &pb.CommitRequest{Database: s.database, Writes: writes, Transaction: txn}
}

// page is what one query of a scan returned.
type page struct {
	docs     []*pb.Document
	readTime *timestamppb.Timestamp
	// cut says the page was ended by the byte bound before the server had
	// sent everything the query asked for.
	cut bool
}

// runQuery reads one page. The stream is read to its end unless the values
// buffered reach scanPageBytes with fewer documents than the query's limit, when
// the page's own context is cancelled and the page is reported cut; at least
// one document is always taken, so a walk always moves.
func (s *Store) runQuery(ctx context.Context, q *pb.StructuredQuery, readTime *timestamppb.Timestamp) (page, error) {
	req := &pb.RunQueryRequest{Parent: s.parent, QueryType: &pb.RunQueryRequest_StructuredQuery{StructuredQuery: q}}
	if readTime != nil {
		req.ConsistencySelector = &pb.RunQueryRequest_ReadTime{ReadTime: readTime}
	}
	limit := -1
	if q.GetLimit() != nil {
		limit = int(q.GetLimit().GetValue())
	}
	ctx, cancel := context.WithCancel(s.outgoing(ctx))
	defer cancel()
	stream, err := s.client.RunQuery(ctx, req, noRetry)
	if err != nil {
		return page{}, err
	}
	var out page
	held := 0
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return page{}, err
		}
		if out.readTime == nil {
			out.readTime = resp.GetReadTime()
		}
		d := resp.GetDocument()
		if d == nil {
			continue
		}
		out.docs = append(out.docs, d)
		held += len(d.GetFields()[fieldValue].GetBytesValue())
		if held >= scanPageBytes && len(out.docs) != limit {
			out.cut = true
			return out, nil
		}
	}
}

// count runs a COUNT aggregation over a query.
func (s *Store) count(ctx context.Context, q *pb.StructuredQuery, readTime *timestamppb.Timestamp) (int64, *timestamppb.Timestamp, error) {
	req := &pb.RunAggregationQueryRequest{
		Parent: s.parent,
		QueryType: &pb.RunAggregationQueryRequest_StructuredAggregationQuery{StructuredAggregationQuery: &pb.StructuredAggregationQuery{
			QueryType: &pb.StructuredAggregationQuery_StructuredQuery{StructuredQuery: q},
			Aggregations: []*pb.StructuredAggregationQuery_Aggregation{{
				Alias:    "n",
				Operator: &pb.StructuredAggregationQuery_Aggregation_Count_{Count: &pb.StructuredAggregationQuery_Aggregation_Count{}},
			}},
		}},
	}
	if readTime != nil {
		req.ConsistencySelector = &pb.RunAggregationQueryRequest_ReadTime{ReadTime: readTime}
	}
	ctx, cancel := context.WithCancel(s.outgoing(ctx))
	defer cancel()
	stream, err := s.client.RunAggregationQuery(ctx, req, noRetry)
	if err != nil {
		return 0, nil, err
	}
	var n int64
	var at *timestamppb.Timestamp
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return n, at, nil
		}
		if err != nil {
			return 0, nil, err
		}
		if at == nil {
			at = resp.GetReadTime()
		}
		if r := resp.GetResult(); r != nil {
			n = r.GetAggregateFields()["n"].GetIntegerValue()
		}
	}
}

// ref is a document reference value, which is what a filter or a cursor on
// the document name compares with; a plain string is refused.
func (s *Store) ref(id string) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_ReferenceValue{ReferenceValue: s.collection + "/" + id}}
}

// nameFilter compares the document name with a reference.
func (s *Store) nameFilter(op pb.StructuredQuery_FieldFilter_Operator, id string) *pb.StructuredQuery_Filter {
	return fieldFilter("__name__", op, s.ref(id))
}

func fieldFilter(field string, op pb.StructuredQuery_FieldFilter_Operator, v *pb.Value) *pb.StructuredQuery_Filter {
	return &pb.StructuredQuery_Filter{FilterType: &pb.StructuredQuery_Filter_FieldFilter{FieldFilter: &pb.StructuredQuery_FieldFilter{
		Field: &pb.StructuredQuery_FieldReference{FieldPath: field}, Op: op, Value: v,
	}}}
}

// rangeQuery is a query over the document IDs [lo, hi) of the store's
// collection, with extra filters ANDed on, unordered. An empty hi is no upper
// bound, which only the raw key space has.
func (s *Store) rangeQuery(lo, hi string, extra ...*pb.StructuredQuery_Filter) *pb.StructuredQuery {
	filters := []*pb.StructuredQuery_Filter{s.nameFilter(pb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL, lo)}
	if hi != "" {
		filters = append(filters, s.nameFilter(pb.StructuredQuery_FieldFilter_LESS_THAN, hi))
	}
	filters = append(filters, extra...)
	return &pb.StructuredQuery{
		From: []*pb.StructuredQuery_CollectionSelector{{CollectionId: s.collectionID}},
		Where: &pb.StructuredQuery_Filter{FilterType: &pb.StructuredQuery_Filter_CompositeFilter{CompositeFilter: &pb.StructuredQuery_CompositeFilter{
			Op: pb.StructuredQuery_CompositeFilter_AND, Filters: filters,
		}}},
	}
}

// ordered orders a query by document name.
func ordered(q *pb.StructuredQuery, desc bool) *pb.StructuredQuery {
	dir := pb.StructuredQuery_ASCENDING
	if desc {
		dir = pb.StructuredQuery_DESCENDING
	}
	q.OrderBy = []*pb.StructuredQuery_Order{{Field: &pb.StructuredQuery_FieldReference{FieldPath: "__name__"}, Direction: dir}}
	return q
}

// lapsedBy is the filter for documents whose expiry is at or before t.
func lapsedBy(t *timestamppb.Timestamp) *pb.StructuredQuery_Filter {
	return fieldFilter(fieldExpiry, pb.StructuredQuery_FieldFilter_LESS_THAN_OR_EQUAL,
		&pb.Value{ValueType: &pb.Value_TimestampValue{TimestampValue: t}})
}

// project limits a query's documents to the named fields; no fields at all
// returns the name and update time and nothing else.
func project(q *pb.StructuredQuery, fields ...string) *pb.StructuredQuery {
	p := &pb.StructuredQuery_Projection{}
	for _, f := range fields {
		p.Fields = append(p.Fields, &pb.StructuredQuery_FieldReference{FieldPath: f})
	}
	q.Select = p
	return q
}

// precondition is what a write requires of the document before it applies.
type precondition uint8

const (
	preNone precondition = iota
	// preAbsent requires the document not to exist.
	preAbsent
	// preAt requires the document to be at an update time.
	preAt
)

// conditionOf builds a write's precondition.
func conditionOf(pre precondition, at *timestamppb.Timestamp) *pb.Precondition {
	switch pre {
	case preAbsent:
		return &pb.Precondition{ConditionType: &pb.Precondition_Exists{Exists: false}}
	case preAt:
		return &pb.Precondition{ConditionType: &pb.Precondition_UpdateTime{UpdateTime: at}}
	default:
		return nil
	}
}

// replaceWrite writes the document's value, its expiry, which a zero time
// leaves out and so clears, and a fresh nonce. Under an encoded key it
// replaces the whole document. Under a raw key it updates those three fields
// and nothing else, creating the document if it is missing, because there the
// document may carry fields other software put in it, which a replace would
// erase.
func (s *Store) replaceWrite(key string, value []byte, expiry time.Time, pre precondition, at *timestamppb.Timestamp) *pb.Write {
	f := fields(value, expiry)
	if s.keys.raw() {
		return s.maskedWrite(key, f, []string{fieldValue, fieldExpiry}, pre, at)
	}
	f[fieldNonce] = nonce(s.keys.tag())
	return &pb.Write{
		Operation:       &pb.Write_Update{Update: &pb.Document{Name: s.docName(key), Fields: f}},
		CurrentDocument: conditionOf(pre, at),
	}
}

// maskedWrite changes only the named fields, and the nonce: a field named and
// given is set, and a field named and not given is removed.
func (s *Store) maskedWrite(key string, f map[string]*pb.Value, mask []string, pre precondition, at *timestamppb.Timestamp) *pb.Write {
	withNonce := make(map[string]*pb.Value, len(f)+1)
	maps.Copy(withNonce, f)
	withNonce[fieldNonce] = nonce(s.keys.tag())
	return &pb.Write{
		Operation:       &pb.Write_Update{Update: &pb.Document{Name: s.docName(key), Fields: withNonce}},
		UpdateMask:      &pb.DocumentMask{FieldPaths: append(append(make([]string, 0, len(mask)+1), mask...), fieldNonce)},
		CurrentDocument: conditionOf(pre, at),
	}
}

// deleteWrite deletes the document.
func (s *Store) deleteWrite(key string, pre precondition, at *timestamppb.Timestamp) *pb.Write {
	return &pb.Write{Operation: &pb.Write_Delete{Delete: s.docName(key)}, CurrentDocument: conditionOf(pre, at)}
}
