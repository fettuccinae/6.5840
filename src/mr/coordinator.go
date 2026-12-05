package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)


type Task struct{
	State int //default 0
	StartTime time.Time
}

type Coordinator struct {
	// Your definitions here.
	nMap int
	nReduce int
	files_names []string
	mapTasks []Task
	mapDone bool
	reduceDone bool
	reduceTasks []Task
	mu sync.Mutex

}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


// func (c *Coordinator) MapTask( args *ExampleArgs, reply *MapTaskReply) error{
// 	if (c.files_len > 0){
// 		reply.Filename = c.files_names[c.files_len-1]
// 		c.files_len--
// 	} else{
// 		reply.Filename = "EOF"
// 	}
// 	return nil
// }

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error{
	c.mu.Lock()
	r_done := 0
	m_done := 0
	reply.NReduce = c.nReduce
	reply.NMap = c.nMap
	reply.Wait = true
	if (!c.mapDone && !c.reduceDone){
		r_done = 0
		m_done = 0

		for i := range c.mapTasks{
			mapTask := &c.mapTasks[i]
			if (mapTask.State == 0){
				reply.TaskId = i
				reply.TaskType = 0
				reply.Filename = c.files_names[i]
				mapTask.State = 1
				mapTask.StartTime = time.Now()
				reply.Wait = false
				// log.Printf("Given task %d to %v", i, reply.Filename)
				break
			} else if (mapTask.State == 1 && (time.Since(mapTask.StartTime) > 10000 * time.Millisecond)){
				reply.TaskId = i
				reply.TaskType = 0
				reply.Filename = c.files_names[i]
				mapTask.State = 1
				mapTask.StartTime = time.Now()
				reply.Wait = false
				break
			} else{
				if (mapTask.State == 2){
					m_done++
				}
				if (m_done == c.nMap){
					c.mapDone = true
					break
				}
			}
		}
		// reply.Wait = true
	}
	if (c.mapDone && !c.reduceDone){
		// log.Printf("Stepped in reduce\n")

		r_done = 0
		m_done = 0

		for i:= range c.reduceTasks{
			reduceTask := &c.reduceTasks[i]
			if (reduceTask.State == 0){
				reply.TaskId = i
				reply.TaskType = 1
				reply.Filename = "We in reduce"
				reduceTask.State = 1
				reduceTask.StartTime = time.Now()
				reply.Wait = false
				break
			} else if (reduceTask.State == 1 && (time.Since(reduceTask.StartTime) > 10000 * time.Millisecond)){
				reply.TaskId = i
				reply.TaskType = 1
				reply.Filename = "We in reduce"
				reduceTask.State = 1
				reduceTask.StartTime = time.Now()
				reply.Wait = false
				break
			} else{
				if (reduceTask.State == 2){
					r_done++
				}
				if (r_done == c.nReduce){
					c.reduceDone = true
					break
				}
			}
		}
		// reply.Wait = true
	} 
	if (c.mapDone && c.reduceDone){
		reply.Exit = true
	}
	c.mu.Unlock()
	return nil


}

func (c *Coordinator) MarkTaskDone(args *MarkTaskDoneArgs, reply *ExampleReply) error{
	// log.Printf("Task was done")
	c.mu.Lock()
	if (args.TaskType == 0){
		c.mapTasks[args.TaskID].State=2
	}
	if (args.TaskType == 1){
		c.reduceTasks[args.TaskID].State=2
	}
	c.mu.Unlock()
	return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false
	c.mu.Lock()
	if c.mapDone && c.reduceDone{
		ret = true
	}
	c.mu.Unlock()
	// Your code here.


	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.nMap = len(files)
	c.nReduce = nReduce
	c.mapTasks = make([]Task, len(files))
	c.reduceTasks = make([]Task, nReduce)
	c.files_names = files
	c.mapDone = false
	c.reduceDone = false

	// Your code here.


	c.server(sockname)
	return &c
}
