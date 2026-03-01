package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"time"
)

const nbLines = 1_000_000_000
const flushRate = 10_000
const valuesBuffer = 100
const jobsBuffer = 5 * valuesBuffer

// From quick profiling overview, channels seemed to be the limiting factor when writing to stdout
// I don't want to spend more time on something fast enough
const nbWorkers = 1

var cities []string

func genStationsList() {
	f, err := os.Open("/home/vigand/random/go/one_billion_rows/data/weather_stations.csv")
	defer f.Close()
	if err != nil {
		panic(err)
	}
	reader := csv.NewReader(f)
	reader.Comma = ';'
	lines, err := reader.ReadAll()
	if err != nil {
		panic(err)
	}

	citiesMap := make(map[string]struct{})
	for _, line := range lines {
		name := line[0]
		if name[0] == '#' {
			continue
		}
		citiesMap[name] = struct{}{}
	}
	cities = slices.Collect(maps.Keys(citiesMap))
}

func buildTestData(jobs <-chan struct{}, out chan<- string) {
	nbCities := len(cities)
	for range jobs {
		city := cities[rand.N(nbCities)]
		v := rand.Int32N(1998) - 999
		r := v % 10
		out <- fmt.Sprintf("%s,%d.%d\n", city, v/10, ((r>>31)|1)*r)
	}
}

func output(values <-chan string, done chan<- struct{}) {
	w := bufio.NewWriter(os.Stdout)
	i := 0
	var err error

	for v := range values {
		i++
		_, err = w.WriteString(v)
		if err != nil {
			panic(err)
		}
		if i%flushRate == 0 {
			err = w.Flush()
			if err != nil {
				panic(err)
			}
		}
	}
	err = w.Flush()
	if err != nil {
		panic(err)
	}
	done <- struct{}{}
}

func do(nbLn int) {
	genStationsList()
	t := time.Now()
	defer func() {
		_, _ = fmt.Fprintf(os.Stderr, "time spent: %s\n", time.Since(t))
	}()
	jobs := make(chan struct{}, jobsBuffer)
	values := make(chan string, valuesBuffer)
	done := make(chan struct{})

	defer close(done)
	wg := sync.WaitGroup{}
	go output(values, done)

	for range nbWorkers {
		wg.Go(func() {
			buildTestData(jobs, values)
		})
	}
	_, _ = fmt.Fprintf(os.Stderr, "Started at: %s\n", t)
	for i := range nbLn {
		jobs <- struct{}{}
		if (i+1)%(nbLines/100) == 0 {
			_, _ = fmt.Fprintf(os.Stderr, "idx %d, %d percent completed\n", i, int(float64(i+1)/nbLines*100))
		}
	}
	close(jobs)
	wg.Wait()
	close(values)
	_ = <-done
}

func main() {
	do(nbLines)
}
