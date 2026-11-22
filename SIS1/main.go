package main

import (
	"SIS1/task"
	"fmt"
)

func main() {
	manager := task.NewManager(task.TextProcessor{})
	if err := manager.Start(2, 3); err != nil {
		fmt.Println("Error starting workers:", err)
		return
	}
	defer manager.Stop()

	inputs := []string{"Hello Go world", "Go uses goroutines", "Workers process different tasks"}
	var ids []int

	for _, input := range inputs {
		t, err := manager.CreateTask(input)
		if err != nil {
			fmt.Println("Error creating task:", err)
			return
		}
		if err := manager.SubmitTask(t.ID); err != nil {
			fmt.Println("Error submitting task:", err)
			return
		}
		ids = append(ids, t.ID)
		fmt.Printf("Submitted Task #%d\n", t.ID)
	}

	manager.Stop() // Wait for all submitted tasks to finish.
	for _, id := range ids {
		t, _ := manager.GetTask(id)
		fmt.Printf("Task #%d | %s | Words: %d, Chars: %d, Vowels: %d\n",
			t.ID, t.Status, t.Result.WordCount, t.Result.CharCount, t.Result.VowelCount)
	}
}
