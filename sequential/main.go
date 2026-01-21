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

	filesChan := scanFiles(logDir)

	resultsChan := make(chan string, 100) // Buffer ไว้เล็กน้อยเพื่อลดการรอ
	doneChan := make(chan bool)
	var wg sync.WaitGroup

	go writeSummary(resultsChan, doneChan)

	numWorkers := 10 
	fmt.Printf("Spawning %d workers...\n", numWorkers)

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go processLog(filesChan, resultsChan, &wg)
	}

	wg.Wait()
	fmt.Println("All workers finished processing.")

	close(resultsChan)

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

    // 2. Start Goroutine
    go func() {
        // 4. อย่าลืม close channel เมื่อส่งหมด (ใช้ defer เพื่อให้ทำงานแน่นอนเมื่อจบฟังก์ชัน)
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

    // 5. คืนค่า Channel ทันที (ไม่ต้องรอ loop จบ)
    return out
}

func processLog(files <-chan string, results chan<- string, wg *sync.WaitGroup) {
	// เมื่อฟังก์ชันจบการทำงาน (ไม่เหลือไฟล์ใน channel แล้ว) ให้ลด Counter ของ WaitGroup
	defer wg.Done()

	// Loop รับชื่อไฟล์จาก channel จนกว่า channel จะถูก close
	for path := range files {
		
		// TIP: การใช้ Anonymous Function (ฟังก์ชันไม่มีชื่อ) ครอบไว้ 
		// เพื่อให้ defer file.Close() ทำงานทันทีเมื่อจบแต่ละไฟล์
		// ป้องกันปัญหา "File Descriptor Exhaustion" (เปิดไฟล์ค้างไว้เยอะเกินไป)
		func() {
			file, err := os.Open(path)
			if err != nil {
				// ถ้าเปิดไฟล์ไม่ได้ ให้ข้ามไฟล์นี้ไปเลย (หรือ log error ตามต้องการ)
				return 
			}
			defer file.Close()

			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Text()
				// ถ้าพบบรรทัดที่มีคำว่า "ERROR"
				if strings.Contains(line, "ERROR") {
					// ส่งบรรทัดนั้นเข้า Channel ผลลัพธ์
					results <- line 
				}
			}
		}()
	}
}
func writeSummary(results <-chan string, done chan<- bool) {
	// 1. สร้างไฟล์ summary.txt
	file, err := os.Create("summary.txt")
	if err != nil {
		fmt.Println("Error creating file:", err)
		// ส่งสัญญาณ done เพื่อกันไม่ให้ Main Deadlock (แม้จะทำงานไม่สำเร็จก็ตาม)
		done <- true
		return
	}
	defer file.Close()

	// ใช้ bufio.NewWriter เพื่อประสิทธิภาพ (เขียนลง Ram ก่อน แล้วค่อย Flush ลง Disk)
	writer := bufio.NewWriter(file)

	// 2. Loop รับข้อมูลจาก results channel
	// Loop นี้จะทำงานไปเรื่อยๆ จนกว่า results channel จะถูก Close จากฝั่งต้นทาง
	for line := range results {
		// เขียนลงไฟล์ (อย่าลืมเติม \n เพราะ channel มักส่งมาแต่ข้อความ)
		_, err := writer.WriteString(line + "\n")
		if err != nil {
			fmt.Println("Error writing line:", err)
		}
	}

	// *สำคัญ* ดันข้อมูลที่ตกค้างใน Buffer ลงไฟล์ให้หมดก่อนจบ
	writer.Flush()

	// 3. ส่งสัญญาณ done <- true
	done <- true
}