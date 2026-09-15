package lincheck_test

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/lincheck"
)

// campaignEnv names the variable that turns the campaign on and says how long
// it runs, as a duration: IQKVS_LINCHECK_CAMPAIGN=2h.
const campaignEnv = "IQKVS_LINCHECK_CAMPAIGN"

// campaignReportEnv names the file the campaign writes its tally to, for a
// workflow to keep. Unset, the tally is only logged.
const campaignReportEnv = "IQKVS_LINCHECK_REPORT"

// campaignStartEnv names where in the sequence of rounds and subjects a
// campaign begins, as a count of subjects, zero when unset. A round is every
// subject once and takes longer than one run is given, so a scheduled run that
// began at the start every time would check the same subjects at the same seed
// every time; the workflow passes its run number, and each run begins further
// on.
const campaignStartEnv = "IQKVS_LINCHECK_START"

// campaignProcs and campaignKeys are what a campaign varies besides the seed,
// which is the rest of what the validation requirements asks of it: varied GOMAXPROCS and key
// concentration, with the shard counts [matrixShards] already varies. Round n
// takes the (n mod len)th of each, and the two lengths are coprime, so every
// pairing comes round within twelve rounds.
//
// Four keys is the most concentrated a campaign runs, and the reason is the
// cross-check rather than Porcupine. The single-key column also hands each
// key's first operations to the standard-library checker in kvtest, which
// searches naively and has no budget; at two keys each key carries about
// ninety operations from sixteen overlapping clients, and the first subject of
// a campaign tried at that size had not finished after fourteen minutes. At
// four keys the same subject finishes in milliseconds.
func campaignProcs() []int { return []int{2, 4, 8, 16} }
func campaignKeys() []int  { return []int{4, 8, 16} }

// cellKey is one row of the tally: a subject and a property, whatever the seed.
type cellKey struct {
	subject  lincheck.Subject
	property lincheck.Property
}

// TestTheCampaign runs the matrix at [lincheck.Campaign]'s sizes, one subject
// at a time, round after round with a new seed each round, until the time it
// was given is spent, and fails on any cell that found an ordering nothing
// explains or a promise nothing checked.
//
// It is the long run the matrix's own test is too short to be, and it does not
// run unless asked, because it is meant for a machine it has to itself: the
// lincheck-campaign workflow runs it under the race detector, and `make
// lincheck-campaign` runs it here. A round is every subject once, at one seed,
// one GOMAXPROCS and one number of keys; the deadline is checked between
// subjects rather than between rounds, because one round at these sizes takes
// longer than some campaigns are given, and a campaign that overran its time
// box would be one nobody could schedule. A failure names the seed, the
// processors and the keys, which is everything needed to run that subject
// again. An unfinished search is counted and not failed, for the reason the
// matrix test gives, and the tally says how many there were so that a campaign
// that finished nothing cannot pass for one that found nothing.
func TestTheCampaign(t *testing.T) {
	spec := os.Getenv(campaignEnv)
	if spec == "" {
		t.Skip("the campaign runs only when " + campaignEnv + " says for how long")
	}
	budget, err := time.ParseDuration(spec)
	if err != nil || budget <= 0 {
		t.Fatalf("%s=%q is not a positive duration", campaignEnv, spec)
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))

	var first int
	if v := os.Getenv(campaignStartEnv); v != "" {
		if first, err = strconv.Atoi(v); err != nil || first < 0 {
			t.Fatalf("%s=%q is not a count", campaignStartEnv, v)
		}
	}

	subjects := lincheck.Subjects(matrixShards())
	properties := lincheck.Properties()
	tally := map[cellKey]map[lincheck.Outcome]int{}
	start := time.Now()
	checked := 0
	for ; checked == 0 || time.Since(start) < budget; checked++ {
		at := first + checked
		round := at / len(subjects)
		subject := subjects[at%len(subjects)]
		seed := uint64(round) + 1
		procs := campaignProcs()[round%len(campaignProcs())]
		keys := campaignKeys()[round%len(campaignKeys())]
		runtime.GOMAXPROCS(procs)
		o := lincheck.Campaign()
		o.Seed = seed
		o.Keys = keys
		for _, c := range lincheck.Run([]lincheck.Subject{subject}, properties, o) {
			k := cellKey{c.Subject, c.Property}
			if tally[k] == nil {
				tally[k] = map[lincheck.Outcome]int{}
			}
			tally[k][c.Outcome]++
			switch c.Outcome { //nolint:exhaustive // Held, unfinished and not-promised are tallied, not failed.
			case lincheck.Violated, lincheck.NotChecked:
				t.Errorf("seed %d, GOMAXPROCS %d, %d keys: %s %s is %s: %s",
					seed, procs, keys, c.Subject, c.Property, c.Outcome, c.Detail)
			}
		}
		t.Logf("round %d, %s: seed %d, GOMAXPROCS %d, %d keys, %s elapsed",
			round+1, subject, seed, procs, keys, time.Since(start).Round(time.Second))
	}

	report := campaignReport(subjects, properties, tally, first, checked, len(subjects), time.Since(start))
	t.Log("\n" + report)
	if path := os.Getenv(campaignReportEnv); path != "" {
		if err := os.WriteFile(path, []byte(report), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// campaignReport renders the tally as a Markdown table, one row per cell and a
// column per outcome, in the matrix's own order.
func campaignReport(subjects []lincheck.Subject, properties []lincheck.Property,
	tally map[cellKey]map[lincheck.Outcome]int, first, checked, perRound int, took time.Duration,
) string {
	outcomes := []lincheck.Outcome{lincheck.Held, lincheck.Unfinished, lincheck.NotPromised, lincheck.Violated, lincheck.NotChecked}
	var b strings.Builder
	fmt.Fprintf(&b, "# Linearizability campaign\n\n"+
		"%d subjects checked in %s, from subject %d of round %d (seed %d) to subject %d of round %d (seed %d), "+
		"%d subjects to a round. Each round is one seed, with GOMAXPROCS cycling through %v and keys through %v.\n\n",
		checked, took.Round(time.Second),
		first%perRound+1, first/perRound+1, first/perRound+1,
		(first+checked-1)%perRound+1, (first+checked-1)/perRound+1, (first+checked-1)/perRound+1,
		perRound, campaignProcs(), campaignKeys())
	b.WriteString("| Subject | Property |")
	for _, o := range outcomes {
		fmt.Fprintf(&b, " %s |", o)
	}
	b.WriteString("\n|---|---|" + strings.Repeat("---:|", len(outcomes)) + "\n")
	for _, s := range subjects {
		for _, p := range properties {
			fmt.Fprintf(&b, "| `%s` | %s |", s, p)
			for _, o := range outcomes {
				fmt.Fprintf(&b, " %d |", tally[cellKey{s, p}][o])
			}
			b.WriteString("\n")
		}
	}
	return b.String()
}
