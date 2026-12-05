package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"time"
	"sort"
	"io"

)

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }


// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname
	
	for{

		task := GetTask()
		if (task.Exit){
			return
		}
		if (task.Wait){
			// fmt.Fprintf(os.Stdout, "WE ARE WAITING NOW")
			time.Sleep(10000 * time.Millisecond)
			continue
		}

		// mapper
		if (task.TaskType == 0){
			// fmt.Fprintf(os.Stdout, fmt.Sprintf("%s\n", task.Filename))
			NReduce := task.NReduce
			file, err := os.Open(task.Filename)
			if err != nil {
			log.Fatalf("%d %s cannot open here %v", task.TaskId, task.Filename, err)
			}
			content, err := ioutil.ReadAll(file)
			if err != nil {
				log.Fatalf("cannot read %v", task.Filename)
			}
			file.Close()
			kva := mapf(task.Filename, string(content))

			//fp init and json encoder inti
			fps := make([]*os.File, task.NReduce)
			encs := make([]*json.Encoder, task.NReduce)
			for y:=0; y < NReduce; y++{
				tf, err := os.CreateTemp(".", fmt.Sprintf("mr-tmp-%d-%d", task.TaskId, y))
				if err != nil {
					log.Fatalf("cannot create temp file: %v", err)
				}
				fps[y] = tf
				encs[y] = json.NewEncoder(tf)
			}

			//creating intermediate temp files for reducers to consume.
			for _, kv := range kva {
				y := ihash(kv.Key) % NReduce
				if err:= encs[y].Encode(&kv); err!= nil{
					log.Fatalf("cant encode kv %v", err)
				}
			}
			for y:=0; y < NReduce; y++{
				fps[y].Close()
				finalName:= fmt.Sprintf("mr-%d-%d", task.TaskId, y)
				if err:= os.Rename(fps[y].Name(), finalName); err != nil{
					log.Fatalf("Cant rename %v", err)
				}
			}
			// mark done on this task
			TellTaskDone(0, task.TaskId)
		// Your worker implementation here.
		// filename := MapTask()
		// fmt.Printf("Filename %v\n", filename)
		// enc := json.NewEncoder(filename)
		// for _, kv := ... {
		// err := enc.Encode(&kv)
		// }

		// uncomment to send the Example RPC to the coordinator.
		// CallExample()
		}

		//Reducer
		if (task.TaskType == 1){
			NMap := task.NMap
			y := task.TaskId

			var intermediate []KeyValue
			for x:=0; x < NMap; x++{
				fp, err := os.Open(fmt.Sprintf("mr-%d-%d", x, y))
				if err != nil {
					log.Fatalf("%d %s cannot open here %v", task.TaskId, task.Filename, err)
				}
				dec := json.NewDecoder(fp)
				for {
					var kv KeyValue
					if err:= dec.Decode(&kv); err!=nil{
						if err == io.EOF {
							break
						}
						log.Fatalf("Decoding error %v", err)
					}
					intermediate = append(intermediate, kv)
				}
				fp.Close()
			}
			sort.Sort(ByKey(intermediate))

			ofile, err := os.Create(fmt.Sprintf("mr-out-%d", y))
			if err != nil{
				log.Fatalf("output file creation error: %v", err)
			}
				//
			// call Reduce on each distinct key in intermediate[],
			// and print the result to mr-out-0.
			//
			i := 0
			for i < len(intermediate) {
				j := i + 1
				for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, intermediate[k].Value)
				}
				output := reducef(intermediate[i].Key, values)

				// this is the correct format for each line of Reduce output.
				fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)

				i = j
			}
			//mark done
			TellTaskDone(1, task.TaskId)
		}

	}

}

func TellTaskDone(TaskType int, TaskID int){
	args := MarkTaskDoneArgs{}
	args.TaskID = TaskID
	args.TaskType = TaskType
	reply := ExampleReply{}
	call("Coordinator.MarkTaskDone", &args, &reply)
}

// Function for mapper worker to ask for tasks
func GetTask() (GetTaskReply){
	args := GetTaskArgs{}
	reply := GetTaskReply{}
	ok := call("Coordinator.GetTask", &args, &reply)
	if ok {
		return reply
	} else {
		fmt.Printf("Call failed here\n")
		return GetTaskReply{}
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err = c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
