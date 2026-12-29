package rsm

import (
	"sync"
	"log"
	"math/rand"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/raft1"
	"6.5840/raftapi"
	"6.5840/tester1"

)

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Me int
	Id int
	Req any
}


type ReaderMsg struct{
	id int
	res any
}


// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.
	waitCh		map[int] chan ReaderMsg
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		waitCh: 	  make(map[int]chan ReaderMsg),
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}
	log.Default().Printf("RSM%d started", rsm.me)
	go rsm.Reader()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}


// Reader helper used to read applyCh and wake up the routine waiting for the op.
func (rsm *RSM) Reader(){
	for commit := range rsm.applyCh{
		if (!commit.CommandValid){
			continue
		}
		op := commit.Command.(Op)
		
		rsm.mu.Lock()
		res := rsm.sm.DoOp(op.Req)

		if ch, ok := rsm.waitCh[commit.CommandIndex]; ok{
			ch <- ReaderMsg{op.Id, res}
			delete(rsm.waitCh, commit.CommandIndex)
		}
		rsm.mu.Unlock()
	}
}


// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.

	// your code here
	id := rand.Int()
	rsm.mu.Lock()
	op := Op{Me: rsm.me, Id: id, Req: req}

	index, term, isLeader := rsm.rf.Start(op)
	if (!isLeader){
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil // i'm dead, try another server.
	}

	ch := make(chan ReaderMsg, 1)
	rsm.waitCh[index] = ch
	rsm.mu.Unlock()

	for {
		select {
		case res := <-ch:
			if (res.id == op.Id){
				return rpc.OK, res.res
			}
		case <- time.After(10 * time.Millisecond):
			currTerm, isLeader := rsm.rf.GetState()
			if !isLeader || currTerm != term{
				return rpc.ErrWrongLeader, nil
			}
		}
		
	}
}
