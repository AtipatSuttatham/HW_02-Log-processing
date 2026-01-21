[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/0yG9Eyfi)
# การทดลอง: Concurrent Log File Processor (ตัวประมวลผลไฟล์ Log แบบขนาน)

**วิชา:** CS 441 Concurrent Programming and Distributed Systems
**หัวข้อ:** Producer-Consumer Pattern, Worker Pools, และ Pipelines

## 1. วัตถุประสงค์ (Objective)
ให้นักศึกษาเข้าใจและสามารถประยุกต์ใช้รูปแบบการเขียนโปรแกรมแบบขนาน (Concurrency Patterns) ในภาษา Go เพื่อแก้ปัญหาจริงได้ โดยเน้นไปที่:
- การสร้าง Worker Pool เพื่อจำกัดจำนวน Goroutine ที่ทำงานพร้อมกัน
- การใช้ Buffered Channels เพื่อลดการรอคอย (Blocking)
- การออกแบบระบบแบบ Pipeline (Generator -> Processors -> Sink)
- การจัดการ File I/O แบบขนาน

## 2. โจทย์ (Problem Statement)
สมมติว่าเรามีระบบ Server ที่สร้างไฟล์ Log จำนวนมาก (เช่น 100 ไฟล์) อยู่ในโฟลเดอร์ `./logs`
เราต้องการโปรแกรมที่ทำหน้าที่:
1. อ่านทุกไฟล์ในโฟลเดอร์นี้
2. ค้นหาบรรทัดที่มีคำว่า "ERROR"
3. รวบรวมบรรทัดเหล่านั้นเขียนลงในไฟล์สรุปไฟล์เดียวชื่อ `summary.txt`

ตรวจสอบโฟลเดอร์ `logs/` จะเห็นไฟล์ `server_1.log` ถึง `server_100.log`
เนื่องจากไฟล์มีจำนวนมาก การทำทีละไฟล์ (Sequential) จะช้าเกินไป ให้นักศึกษาเขียนโปรแกรมโดยใช้ Goroutines เพื่อประมวลผลหลายไฟล์พร้อมกัน

## 4. ขั้นตอนการทดลอง (Step-by-Step Implementation)
ให้สร้างไฟล์ `main.go` และทำตามขั้นตอนดังนี้:

### Step 1: ออกแบบ Pipeline Architecture
เราจะแบ่งการทำงานออกเป็น 3 ส่วนหลัก (Stages):
1. **Generator:** สแกนหาชื่อไฟล์ทั้งหมด ส่งเข้า Channel
2. **Worker Pool:** รับชื่อไฟล์ -> เปิดไฟล์ -> หาคำว่า ERROR -> ส่งผลลัพธ์เข้า Channel
3. **Writer (Sink):** รับผลลัพธ์ -> เขียนลงไฟล์ `summary.txt`

### Step 2: สร้าง Generator
สร้างฟังก์ชัน `scanFiles` ที่รับ path ของโฟลเดอร์ และส่งคืน Channel ของ string (`<-chan string`)

```go
func scanFiles(dir string) <-chan string {
    // 1. สร้าง Channel
    // 2. Start Goroutine เพื่ออ่านชื่อไฟล์ (ioutil.ReadDir หรือ os.ReadDir)
    // 3. ส่งชื่อไฟล์เข้า Channel
    // 4. อย่าลืม close channel เมื่อส่งหมด
    // 5. คืนค่า Channel
}
```

### Step 3: สร้าง Worker (Consumer)
สร้างฟังก์ชัน `processLog` ที่ทำหน้าที่เป็น Worker
- **Input:** รับ Channel ชื่อไฟล์ (`<-chan string`)
- **Output:** ส่งบรรทัดที่เจอ ERROR เข้า Channel ผลลัพธ์ (`chan<- string`)
- **Sync:** รับ `*sync.WaitGroup` เพื่อบอกว่าทำงานเสร็จเมื่อไหร่

```go
func processLog(files <-chan string, results chan<- string, wg *sync.WaitGroup) {
    defer wg.Done()
    // Loop รับชื่อไฟล์จาก channel
    //   เปิดไฟล์
    //   ใช้ bufio.Scanner อ่านทีละบรรทัด
    //   ถ้า strings.Contains(line, "ERROR") -> ส่งเข้า results
    //   ปิดไฟล์
}
```

### Step 4: สร้าง Writer (Sink)
สร้างฟังก์ชัน `writeSummary` เพื่อเขียนไฟล์สรุป
- **Input:** รับ Channel ผลลัพธ์ (`<-chan string`)
- **Signal:** รับ Channel done เพื่อบอก main ว่าเขียนไฟล์เสร็จแล้ว

```go
func writeSummary(results <-chan string, done chan<- bool) {
    // สร้างไฟล์ summary.txt
    // Loop รับข้อมูลจาก results channel
    //   เขียนลงไฟล์
    // ส่งสัญญาณ done <- true
}
```

### Step 5: รวมทุกอย่างใน main()
- เรียก `scanFiles("./logs")`
- สร้าง results channel และ done channel
- สร้าง `sync.WaitGroup`
- เริ่ม Writer (Sink) ใน Goroutine แยก
- เริ่ม Workers (เช่น 5-10 ตัว) ใน Loop
  - เรียก `go processLog(...)`
  - อย่าลืม `wg.Add(1)`
- รอให้ Workers ทั้งหมดทำงานเสร็จ (`wg.Wait()`)
- ปิด results channel (เพื่อบอก Writer ว่าไม่มีข้อมูลแล้ว)
- รอสัญญาณจาก done channel (เพื่อให้มั่นใจว่าไฟล์ถูกเขียนจนเสร็จสมบูรณ์)

## 5. คำถามท้ายการทดลอง (Discussion)
1. ถ้าเราไม่ใช้ Worker Pool แต่สร้าง 1 Goroutine ต่อ 1 ไฟล์ (เช่นมี 10,000 ไฟล์) จะเกิดปัญหาอะไรขึ้นกับระบบปฏิบัติการ (OS)? (ใบ้: File Descriptors)
2. ทำไมเราต้องมี Goroutine แยกสำหรับ `writeSummary`? ถ้าให้ Worker แต่ละตัวเขียนลงไฟล์ `summary.txt` เองโดยใช้ Mutex จะมีผลเสียอย่างไร?
3. ลองปรับจำนวน Worker (เช่น 1, 5, 100) แล้วจับเวลาการทำงาน (`time ./main`). จำนวน Worker ที่มากที่สุดทำให้งานเสร็จเร็วที่สุดเสมอไปหรือไม่? เพราะเหตุใด?

## 6. โบนัส (Challenge)
- **Progress Bar:** เพิ่มการแสดงผลว่าประมวลผลไปกี่ไฟล์แล้ว (เช่น Processed: 25/100) โดยไม่ให้ Race Condition กับการทำงานหลัก
- **Error Handling:** ถ้าเปิดไฟล์ไม่ได้ ให้ส่ง error ไปยัง error channel แยกต่างหาก แล้วพิมพ์สรุปตอนจบ
