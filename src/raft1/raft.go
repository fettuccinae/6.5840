package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

//Raft log item (need term with each command associated)
type LogItem struct{
	Term int
	Command any
}


// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	lastSnapIndex int
	lastSnapTerm int

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	// from fig 2 for election state
	//election
	currentTerm int
	votedFor int
	role int // 0 1 2
	lastHeard time.Time
	electionTimeout time.Duration

	//logs
	log []LogItem
	commitIndex int
	lastApplied int

	//leader
	nextIndex []int
	matchIndex []int

	applyCh chan raftapi.ApplyMsg

}
// log indexer helpers, use locks
func (rf *Raft) lastLogIndex() int{
	return (rf.lastSnapIndex + len(rf.log) - 1)
}
func (rf *Raft) logTerm(logicalIndex int) int{
	return (rf.log[logicalIndex - rf.lastSnapIndex].Term)
}
func (rf *Raft) logIndex(logicalIndex int) int{
	return logicalIndex - rf.lastSnapIndex
}



// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool
	// Your code here (3A).
	term = rf.currentTerm
	if rf.role == 2{
		isleader = true
	} else{
		isleader = false
	}
	
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
//called while holding the rf lock
func (rf *Raft) persist(snapshot []byte) {
	// Your code here (3C).
	// Example:
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastSnapIndex)
	e.Encode(rf.lastSnapTerm)
	raftstate := w.Bytes()
	if (snapshot == nil){
		rf.persister.Save(raftstate, rf.persister.ReadSnapshot())
	} else{
		rf.persister.Save(raftstate, snapshot)
	}
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	rf.mu.Lock()
	defer rf.mu.Unlock()
	
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogItem
	var lastSnapIndex int
	var lastSnapTerm int
	if d.Decode(&currentTerm) != nil ||
	   d.Decode(&votedFor) != nil || d.Decode(&log) != nil || d.Decode(&lastSnapIndex) != nil|| d.Decode(&lastSnapTerm)!= nil{
	  rf.dlog(dDrop, "Error decoding")
	} else {
	  rf.currentTerm = currentTerm
	  rf.votedFor = votedFor
	  rf.log = log
	  rf.lastSnapIndex = lastSnapIndex
	  rf.lastSnapTerm = lastSnapTerm
	  rf.commitIndex = rf.lastSnapIndex
	  rf.lastApplied = rf.lastSnapIndex
	}
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
	
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastSnapIndex || index > rf.lastLogIndex() {
		return
	}
	rf.dlog(dClient, "Snapshot stargts here with index: %d, lenght of log: %d", index, rf.lastSnapIndex+ len(rf.log))
	physical_idx := rf.logIndex(index)
	rf.lastSnapIndex = index
	rf.lastSnapTerm = rf.log[physical_idx].Term
	rf.log = rf.log[(physical_idx):]
	rf.dlog(dElse, " lenght of log: %d",  len(rf.log))

	rf.persist(snapshot)

}


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term int
	CandidateID int
	LastLogIndex int
	LastLogTerm int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term int
	VoteGranted bool

}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	argTerm := args.Term
	if (argTerm < rf.currentTerm){
		rf.dlog(dDrop, "RV_DENY <-S%d argTerm=%d (stale)", args.CandidateID, argTerm)
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
		return
	}
	if (argTerm > rf.currentTerm){
		rf.currentTerm = argTerm
		rf.role = 0
		rf.votedFor = -1
		rf.persist(nil)
		rf.dlog(dTerm, "STEPDOWN <-S%d newTerm=%d (via RV)", args.CandidateID, argTerm)
	}
	reply.Term = rf.currentTerm

	// need this for the case when term is updated but vote is yet uncasted for a new election.
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID){
		n := rf.lastLogIndex()
		if (args.LastLogTerm > rf.logTerm(n) || (args.LastLogTerm == rf.logTerm(n) && n <= args.LastLogIndex)){
			rf.votedFor = args.CandidateID
			reply.VoteGranted = true
			rf.resetElectionTimer()
			rf.persist(nil)
			rf.dlog(dVote, "GRANT ->S%d argLastIdx=%d argLastTerm=%d", args.CandidateID, args.LastLogIndex, args.LastLogTerm)
		} else {
			rf.dlog(dVote, "DENY ->S%d myLastTerm=%d argLastTerm=%d (log)", args.CandidateID, rf.logTerm(n), args.LastLogTerm)
		}
	} else{
		reply.VoteGranted = false
		rf.dlog(dVote, "DENY ->S%d votedFor=S%d", args.CandidateID, rf.votedFor)
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}


func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock() 
		if (rf.role != 2 && time.Since(rf.lastHeard) >= rf.electionTimeout){
			rf.startElection()
		}
		rf.mu.Unlock()
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}


func (rf *Raft) startElection(){
	rf.role = 1
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist(nil)
	rf.resetElectionTimer()
	rf.dlog(dTerm, "ELECTION_START logLen=%d timeout=%v", rf.lastLogIndex()+1, rf.electionTimeout)
	term := rf.currentTerm
	votes := 1
	args := RequestVoteArgs{term, rf.me, rf.lastLogIndex(), rf.logTerm(rf.lastLogIndex())}
	for idx := range(rf.peers){
		if (idx == rf.me){
			continue
		}
		go func(server int, term int, args RequestVoteArgs){
			
			reply := RequestVoteReply{}
			ok := rf.sendRequestVote(server, &args, &reply)
			if !ok {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm{
				rf.currentTerm = reply.Term
				rf.role = 0
				rf.votedFor = -1
				rf.persist(nil)
				rf.dlog(dTerm, "STEPDOWN <-S%d replyTerm=%d (via RV reply)", server, reply.Term)
				return
			}
			if rf.role != 1 || rf.currentTerm != term {
    			return
			}

			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2{
					rf.role = 2
					rf.dlog(dLeader, "ELECTED votes=%d/%d logLen=%d", votes, len(rf.peers), rf.lastLogIndex()+1)
					rf.nextIndex = make([]int, len(rf.peers))
					rf.matchIndex = make([]int, len(rf.peers))
					for i := range rf.peers{
						rf.nextIndex[i] = rf.lastLogIndex()+1
						rf.matchIndex[i] = 0
					}
					go rf.sendHeartbeats(term)
				}
			}

		}(idx, term, args)
	}

}


func (rf *Raft) resetElectionTimer(){
	rf.lastHeard = time.Now()
	rf.electionTimeout = time.Duration(300 + (rand.Int63() % 300))* time.Millisecond
}



// AppendEntries RPC struct
type AppendEntriesArgs struct{
	Term int
	LeaderID int
	PrevLogIndex int
	PrevLogTerm int
	Entries []LogItem
	LeaderCommitIndex int
}

type AppendEntriesReply struct{
	Term int
	Success bool
	XTerm int
	XIndex int
	XLen int
}

// AppendEntries handler
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if (args.Term < rf.currentTerm){
		rf.dlog(dDrop, "AE_REJECT <-S%d argTerm=%d (stale)", args.LeaderID, args.Term)
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}
	if (args.Term > rf.currentTerm){
		rf.votedFor = -1
		rf.currentTerm = args.Term
		rf.persist(nil)
		rf.dlog(dTerm, "STEPDOWN <-S%d newTerm=%d (via AE)", args.LeaderID, args.Term)
	}
	rf.role = 0
	rf.resetElectionTimer()
	//adding new entries
	reply.Success = false
	// make sure previous idx termss are same, raft guarntee if index and term is same, everything before is same
	rf.dlog(dElse, "Sometimes negative number here. Prev Log term: %d")
	if (args.PrevLogIndex < rf.lastSnapIndex){
		reply.Success = true
		return
	}
	if (args.PrevLogIndex >= rf.lastSnapIndex && args.PrevLogIndex <= rf.lastLogIndex() && args.PrevLogTerm == rf.logTerm(args.PrevLogIndex)){
		// leader sent some entries
		if (len(args.Entries) != 0){
			for i, entry := range args.Entries{
				idx := args.PrevLogIndex + i+1
				if (idx < rf.lastLogIndex()+1){
					if (rf.logTerm(idx) != entry.Term){
						//snapshot stuff here
						rf.log = rf.log[:rf.logIndex(idx)]
						rf.log = append(rf.log, entry)
					}
				} else{
					rf.log = append(rf.log, entry)
				}
			}
			rf.persist(nil)
			rf.dlog(dAppend, "AE_RECV <-S%d OK prevIdx=%d n=%d newLogLen=%d", args.LeaderID, args.PrevLogIndex, len(args.Entries), rf.lastLogIndex()+1)
		}
		if (args.LeaderCommitIndex > rf.commitIndex){
			newCommit := min(args.PrevLogIndex + len(args.Entries), args.LeaderCommitIndex)
			if (newCommit > rf.commitIndex){
				rf.commitIndex = newCommit
				rf.dlog(dCommit, "New COMMIT <-S%d commitIdx=%d logLen=%d", args.LeaderID, rf.commitIndex, rf.lastLogIndex()+1)
			}
		}
		reply.Success = true
		
	} else{
		rf.dlog(dAppend, "AE_RECV <-S%d REJECT prevIdx=%d prevTerm=%d myLastIdx=%d myLastTerm=%d n=%d",
			args.LeaderID, args.PrevLogIndex, args.PrevLogTerm, rf.lastLogIndex(), rf.logTerm(rf.lastLogIndex()), len(args.Entries))
	}
	//optimization reply
	if (reply.Success == false && args.PrevLogIndex >= rf.lastSnapIndex && args.PrevLogIndex <= rf.lastLogIndex()){
		reply.XTerm = rf.logTerm(args.PrevLogIndex)
		for r_idx := rf.lastLogIndex(); r_idx > rf.lastSnapIndex; r_idx-- {
			if (rf.logTerm(r_idx) == reply.XTerm){
				reply.XIndex = r_idx
			}
			if (rf.logTerm(r_idx) < reply.XTerm){
				break
			}
		}
	}
	reply.XLen = rf.lastLogIndex()+1
	reply.Term = rf.currentTerm
	
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Your code here (3B).
	if (rf.role != 2){
		return index, term, !isLeader 
	}
	logItem := LogItem{rf.currentTerm, command}
	rf.log = append(rf.log, logItem)
	index = rf.lastLogIndex()
	term = rf.currentTerm
	rf.persist(nil)
	rf.dlog(dClient, "START idx=%d logLen=%d", index, rf.lastLogIndex()+1)
	// go rf.sendHeartbeats(term)
	for idx := range(rf.peers){
		if (idx == rf.me){
			continue
		}
		go rf.sendAppendEntry(idx, term)
	}

	return index, term, isLeader
}


func (rf *Raft) sendHeartbeats(term int){
	for true{
		rf.mu.Lock()

		if (rf.role != 2 || rf.currentTerm != term){
			rf.mu.Unlock()
			return
		}
		peers:= rf.peers
		me := rf.me
		rf.mu.Unlock()
		for idx := range(peers){
			if (idx == me){
				continue
			}
			go rf.sendAppendEntry(idx, term)
		}
		time.Sleep(100* time.Millisecond)
	}
}


func (rf *Raft) sendAppendEntry(server int, term int){
				rf.mu.Lock()
				if (rf.role != 2 || rf.currentTerm != term){
					rf.mu.Unlock()
					return
				}

				entries := make([]LogItem, 0)
				lastLogIndex := rf.lastLogIndex()
				prevLogIndex := max(0, rf.nextIndex[server]-1)
				if (rf.logIndex(prevLogIndex) < 0){
						rf.dlog(dElse, "Too old client %d", server)
						rf.mu.Unlock()
						go rf.sendSnapshot(server)
						return

				}
				rf.dlog(dElse, "For server S%d Previous log index: %d, haram: %d, someother: %d",server, prevLogIndex, rf.logIndex(prevLogIndex), rf.lastSnapIndex)
				prevLogTerm := rf.logTerm(prevLogIndex)
				if (rf.nextIndex[server] <= lastLogIndex){
					entries = append([]LogItem(nil), rf.log[rf.logIndex(rf.nextIndex[server]):]...)
				}
				args := AppendEntriesArgs{rf.currentTerm, rf.me, prevLogIndex, prevLogTerm, entries, rf.commitIndex}
				reply := AppendEntriesReply{}
				rf.dlog(dAppend, "AE->S%d prevIdx=%d prevTerm=%d n=%d commit=%d", server, prevLogIndex, prevLogTerm, len(entries), rf.commitIndex)

				rf.mu.Unlock()
				ok := rf.peers[server].Call("Raft.AppendEntries", &args, &reply)
				if (!ok){
					rf.mu.Lock()
					rf.dlog(dDrop, "AE->S%d FAILED (network)", server)
					rf.mu.Unlock()
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()
				// stale leader
				if (reply.Term > rf.currentTerm){
					rf.role = 0
					rf.votedFor = -1
					rf.currentTerm = reply.Term
					rf.persist(nil)
					rf.dlog(dTerm, "STEPDOWN <-S%d replyTerm=%d (via AE reply)", server, reply.Term)
					return
				}
				if (rf.role != 2 || rf.currentTerm != args.Term){
					return
				}
				// appended
				if (reply.Success == true){
					newMatch := prevLogIndex + len(entries)
					if (newMatch > rf.matchIndex[server]){
						rf.matchIndex[server] = newMatch
					}
					if (newMatch+1 > rf.nextIndex[server]){
						rf.nextIndex[server] = newMatch+1
					}
					if (len(entries) != 0){
						rf.dlog(dAppend, "AE<-S%d OK nextIdx=%d matchIdx=%d", server, rf.nextIndex[server], rf.matchIndex[server])
					}
				}
				if (reply.Success == false){
					if (rf.nextIndex[server] != prevLogIndex+1){
						return
					}
					if (reply.XTerm == 0 || reply.XIndex == 0){
						rf.nextIndex[server] = max(1, min(reply.XLen, rf.lastLogIndex()+1))
						rf.dlog(dAppend, "AE<-S%d REJECT dec nextIdx=%d", server, rf.nextIndex[server])
						return
					}
					if (reply.XIndex <= rf.lastSnapIndex){
						rf.dlog(dElse, "Too old client")
						go rf.sendSnapshot(server)
						return
					}

					lastEntryForXTerm := 0
					for idx := rf.lastSnapIndex+1; idx <rf.lastLogIndex()+1; idx++{
						if (rf.logTerm(idx) == reply.XTerm){
							lastEntryForXTerm = idx
						}
						if (rf.logTerm(idx) > reply.XTerm){
							break
						}
					}
					
					if (lastEntryForXTerm == 0){
						rf.nextIndex[server] = max(1, min(reply.XIndex, rf.lastLogIndex()+1))
					} else {
						rf.nextIndex[server] = max(1, min(lastEntryForXTerm+1, rf.lastLogIndex()+1))
					}

					
					// rf.nextIndex[server]--
					// rf.nextIndex[server] = max(1, rf.nextIndex[server])
					rf.dlog(dAppend, "AE<-S%d REJECT dec nextIdx=%d", server, rf.nextIndex[server])
				}
	}


func (rf *Raft) commiter(){
	for true {
		rf.mu.Lock()
		if (rf.role != 2 || rf.commitIndex == rf.lastLogIndex()){
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		for n := rf.lastLogIndex(); n > rf.commitIndex; n--{
			if (rf.logTerm(n) != rf.currentTerm){
				continue
			}
			count := 1
			for idx := range(rf.peers){
				if (idx == rf.me){
					continue
				}
				if (rf.matchIndex[idx] >= n){
					count++
				}
			}
			if (count > len(rf.peers)/2){
				rf.commitIndex = n
				rf.dlog(dCommit, "COMMIT commitIdx=%d count=%d/%d votedLogLen=%d", rf.commitIndex, count, len(rf.peers), n)
				break
			}
		}
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}


func (rf *Raft) sendMsg(){
	for true{
		rf.mu.Lock()
		var msgs []raftapi.ApplyMsg

		for (rf.lastApplied < rf.commitIndex){
			rf.lastApplied++
			rf.dlog(dApply, "APPLY idx=%d commitIdx=%d", rf.lastApplied, rf.commitIndex)
			msgs = append(msgs, raftapi.ApplyMsg{CommandValid: true, Command: rf.log[rf.logIndex(rf.lastApplied)].Command, CommandIndex: rf.lastApplied}) 
		}
		rf.mu.Unlock()
		for _, msg := range msgs{
			rf.applyCh <- msg
		}
		time.Sleep(10 * time.Millisecond)
	}
}


// SnapshotRPC struct
type SnapshotRPCArgs struct{
	Term int
	LeaderID int
	LastSnapIndex int
	LastSnapTerm int
	Offset int
	Data []byte
	Log []LogItem
	Done bool
}

type SnapshotRPCReply struct{
	Term int
}

func (rf *Raft) sendSnapshot(server int){
	rf.mu.Lock()
	rf.dlog(dElse, "Snapshot sending %d", server)
	args := SnapshotRPCArgs{rf.currentTerm, rf.me, rf.lastSnapIndex, rf.lastSnapTerm, 0, rf.persister.ReadSnapshot(), rf.log, true}
	rf.dlog(dElse, "Size of snapshot%d", rf.persister.SnapshotSize())
	reply := SnapshotRPCReply{}
	rf.mu.Unlock()
	ok := rf.peers[server].Call("Raft.InstallSnapshot", &args, &reply)
	if (!ok){
		rf.mu.Lock()
		rf.dlog(dElse, "Snapshot succesffulyy installed by %d", server)
		rf.mu.Unlock()
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if (reply.Term > rf.currentTerm){
		rf.role = 0
		rf.votedFor = -1
		rf.currentTerm = reply.Term
		rf.persist(nil)
		rf.dlog(dTerm, "STEPDOWN <-S%d replyTerm=%d (via AE reply)", server, reply.Term)
		return
	}
	rf.nextIndex[server] = rf.lastLogIndex()+1
	rf.matchIndex[server] = rf.lastLogIndex()

	rf.dlog(dElse, "Snapshot succesffulyy installed by %d", server)
}

func (rf *Raft) InstallSnapshot(args *SnapshotRPCArgs, reply *SnapshotRPCReply){
	rf.mu.Lock()
	reply.Term = rf.currentTerm
	if (args.Term < rf.currentTerm){
		rf.mu.Unlock()
		return
	}
	if args.LastSnapIndex <= rf.lastSnapIndex || args.LastSnapIndex <= rf.commitIndex {
		rf.mu.Unlock()
		return
	}

	rf.lastSnapIndex = args.LastSnapIndex
	rf.lastSnapTerm = args.LastSnapTerm
	rf.log = args.Log
	rf.commitIndex = rf.lastSnapIndex
	rf.lastApplied = rf.lastSnapIndex
	rf.currentTerm = args.Term
	
	rf.persist(args.Data)

	snap_msg := raftapi.ApplyMsg{SnapshotValid: true, Snapshot: args.Data, SnapshotTerm: rf.lastSnapTerm, SnapshotIndex: rf.lastSnapIndex}
	rf.dlog(dApply, "APPLYing snapshot idx=%d commitIdx=%d", rf.lastApplied, rf.commitIndex)
	rf.mu.Unlock()
	rf.applyCh <- snap_msg
	// rf.mu.Lock()
	// rf.mu.Unlock()
	


}



// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	rf.currentTerm = 0
	rf.role = 0 //follower
	rf.votedFor = -1
	rf.lastHeard = time.Now()
	rf.resetElectionTimer()
	rf.applyCh = applyCh
	rf.log = make([]LogItem, 1)
	rf.log[0].Command = nil
	rf.log[0].Term = 0

	for i := range rf.nextIndex{
		rf.nextIndex[i] = 1
	}

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	rf.dlog(dTerm, "INIT logLen=%d timeout=%v", rf.lastLogIndex()+1, rf.electionTimeout)

	// start ticker goroutine to start elections
	go rf.ticker()

	// start checking for new commits
	go rf.commiter()

	// start sending output to applyCh channel.
	go rf.sendMsg()


	return rf
}
