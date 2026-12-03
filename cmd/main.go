package main

import (
	"fmt"
	"net/http"
)

//main functional server which begins the  cordinator only after its called

func helloHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Println(w, "Hello World")
}

func main() {

	http.HandleFunc("/", helloHandler)

	fmt.Println("Server running on :8080")
	err := http.ListenAndServe(":8080", nil)

	if err != nil {
		panic(err)
	}

}