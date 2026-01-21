package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"sync"
)

// main is the entry point of the sequential log processor
func main() {
	startTime := time.Now()
	// fmt.Println("Starting Sequential Log Processor...")
	fmt.Println("Starting Concurrent Log Processor...")

	
	logDir := "./logs"
	if _, err := os.Stat(logDir); os.IsNotExist(err) {
		logDir = "../logs"
	}

	// เรียก scanFiles("./logs")
	filesChan := scanFiles(logDir)
	// สร้าง results channel และ done channel
	resultsChan := make(chan string, 100) // Buffer ไว้เล็กน้อยเพื่อลดการรอ
	doneChan := make(chan bool)
	// สร้าง sync.WaitGroup
	var wg sync.WaitGroup

	// เริ่ม Writer (Sink) ใน Goroutine แยก
	go writeSummary(resultsChan, doneChan)

	numWorkers := 10 
	fmt.Printf("Spawning %d workers...\n", numWorkers)

	// เริ่ม Workers (เช่น 5-10 ตัว) ใน Loopเรียก go processLog(...)
	for i := 0; i < numWorkers; i++ {
		// อย่าลืม wg.Add(1)
		wg.Add(1)
		go processLog(filesChan, resultsChan, &wg)
	}

	// รอให้ Workers ทั้งหมดทำงานเสร็จ (wg.Wait())
	wg.Wait()
	fmt.Println("All workers finished processing.")

	// ปิด results channel (เพื่อบอก Writer ว่าไม่มีข้อมูลแล้ว)
	close(resultsChan)

	// รอสัญญาณจาก done channel (เพื่อให้มั่นใจว่าไฟล์ถูกเขียนจนเสร็จสมบูรณ์)
	<-doneChan
	fmt.Println("Writer finished writing to summary.txt.")

	duration := time.Since(startTime)
	fmt.Println("--------------------------------------------------")
	fmt.Printf("Processing Complete.\n")
	fmt.Printf("Time Taken: %v\n", duration)

	logFile, err := os.OpenFile("concurrent_runlog.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Printf("Error opening runlog: %v\n", err)
	} else {
		defer logFile.Close()
		timestamp := time.Now().Format("2006-01-02 15:04:05")
		stats := fmt.Sprintf("[%s] Mode: Concurrent, Workers: %d, Time: %v\n", timestamp, numWorkers, duration)
		if _, err := logFile.WriteString(stats); err != nil {
			fmt.Printf("Error writing to runlog: %v\n", err)
		}
	}

	// // Try current directory first, then parent directory
	// logDir := "./logs"
	// if _, err := os.Stat(logDir); os.IsNotExist(err) {
	// 	logDir = "../logs"
	// }
	// outputFile := "sequential_summary.txt"

	// // 1. Get list of log files
	// files, err := getLogFiles(logDir)
	// if err != nil {
	// 	fmt.Printf("Error getting log files: %v\n", err)
	// 	return
	// }
	// fmt.Printf("Found %d log files.\n", len(files))

	// // 2. Create output file
	// out, err := os.Create(outputFile)
	// if err != nil {
	// 	fmt.Printf("Error creating output file: %v\n", err)
	// 	return
	// }
	// defer out.Close()

	// writer := bufio.NewWriter(out)

	// // 3. Process each file sequentially
	// processedCount := 0
	// errorLineCount := 0

	// for _, file := range files {
	// 	count, err := processLogFile(file, writer)
	// 	if err != nil {
	// 		fmt.Printf("Error processing file %s: %v\n", file, err) // Simple error handling
	// 		continue
	// 	}
	// 	errorLineCount += count
	// 	processedCount++
	// }

	// // Flush writer to ensure all data is written
	// writer.Flush()

	// duration := time.Since(startTime)
	// fmt.Println("--------------------------------------------------")
	// fmt.Printf("Processing Complete.\n")
	// fmt.Printf("Files Processed: %d\n", processedCount)
	// fmt.Printf("Total Error Lines Found: %d\n", errorLineCount)
	// fmt.Printf("Time Taken: %v\n", duration)

	// // Write stats to runlog
	// logFile, err := os.OpenFile("sequential_runlog.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	// if err != nil {
	// 	fmt.Printf("Error opening runlog: %v\n", err)
	// } else {
	// 	defer logFile.Close()
	// 	timestamp := time.Now().Format("2006-01-02 15:04:05")
	// 	stats := fmt.Sprintf("[%s] Files: %d, Errors: %d, Time: %v\n", timestamp, processedCount, errorLineCount, duration)
	// 	if _, err := logFile.WriteString(stats); err != nil {
	// 		fmt.Printf("Error writing to runlog: %v\n", err)
	// 	}
	// }
}

// getLogFiles scans the directory and returns a slice of file paths
func getLogFiles(dir string) ([]string, error) {
	var files []string
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".log") {
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	return files, nil
}



// processLogFile reads a single log file, finds "ERROR" lines, and writes them to the writer
// Returns the number of error lines found
func processLogFile(path string, writer *bufio.Writer) (int, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	count := 0
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "ERROR") {
			_, err := writer.WriteString(line + "\n")
			if err != nil {
				return count, err
			}
			count++
		}
	}

	if err := scanner.Err(); err != nil {
		return count, err
	}

	return count, nil
}

func scanFiles(dir string) <-chan string {
    // 1. สร้าง Channel
    out := make(chan string)

    // 2. Start Goroutine เพื่ออ่านชื่อไฟล์ (ioutil.ReadDir หรือ os.ReadDir)
    go func() {
        // 4. อย่าลืม close channel เมื่อส่งหมด 
        defer close(out)

        entries, err := os.ReadDir(dir)
        if err != nil {
            return
        }

        for _, entry := range entries {
            if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".log") {
                // 3. ส่งชื่อไฟล์เข้า Channel
                out <- filepath.Join(dir, entry.Name())
            }
        }
    }()

    // 5. คืนค่า Channel 
    return out
}

func processLog(files <-chan string, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()

	// Loop รับชื่อไฟล์จาก channel 
	for path := range files {
		func() {
			// เปิดไฟล์
			file, err := os.Open(path)
			if err != nil {
				return 
			}
			// ปิดไฟล์
			defer file.Close()
			// ใช้ bufio.Scanner อ่านทีละบรรทัด
			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Text()
				// ถ้า strings.Contains(line, "ERROR") -> ส่งเข้า results
				if strings.Contains(line, "ERROR") {
					results <- line 
				}
			}
		}()
	}
}
func writeSummary(results <-chan string, done chan<- bool) {
	// สร้างไฟล์ summary.txt
	file, err := os.Create("summary.txt")
	if err != nil {
		fmt.Println("Error creating file:", err)
		done <- true
		return
	}
	defer file.Close()

	writer := bufio.NewWriter(file)

	// Loop รับข้อมูลจาก results channel
	for line := range results {
		// เขียนลงไฟล์
		_, err := writer.WriteString(line + "\n")
		if err != nil {
			fmt.Println("Error writing line:", err)
		}
	}

	writer.Flush()

	// ส่งสัญญาณ done <- true
	done <- true
}