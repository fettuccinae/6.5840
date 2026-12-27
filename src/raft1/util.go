package raft

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"time"
)

const Debug = false

type logTopic string

const (
	dClient logTopic = "CLNT" // Start() called by client/service
	dCommit logTopic = "CMIT" // commitIndex advanced
	dApply  logTopic = "APLY" // entry applied to applyCh
	dLeader logTopic = "LEAD" // elected leader
	dVote   logTopic = "VOTE" // RequestVote sent/handled
	dTerm   logTopic = "TERM" // election started / term changed / stepdown
	dAppend logTopic = "APND" // AppendEntries sent/handled/replied
	dDrop   logTopic = "DROP" // failed RPC or rejected stale term
	dElse   logTopic = "ELSE"
)

var debugVerbosity int

func init() {
	v := os.Getenv("VERBOSE")
	if v != "" {
		if level, err := strconv.Atoi(v); err == nil {
			debugVerbosity = level
		}
	}
}

func debugEnabled() bool {
	return Debug || debugVerbosity >= 1
}

func roleName(role int) string {
	switch role {
	case 0:
		return "FOLL"
	case 1:
		return "CAND"
	case 2:
		return "LEAD"
	default:
		return "UNKN"
	}
}

// dlog prints a structure log line.
// Caller must hold rf.mu.
func (rf *Raft) dlog(topic logTopic, format string, a ...interface{}) {
	if !debugEnabled() {
		return
	}
	ts := time.Now().Format("15:04:05.000")
	prefix := fmt.Sprintf("%s [S%d T%d %s] %-4s ", ts, rf.me, rf.currentTerm, roleName(rf.role), string(topic))
	fmt.Fprintf(os.Stderr, prefix+format+"\n", a...)
}

func DPrintf(format string, a ...interface{}) {
	if debugEnabled() {
		log.Printf(format, a...)
	}
}
