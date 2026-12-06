# System Monitor

Live system stats in the browser. One Go binary, one page, pushed over WebSocket.
 
## Run
 
```sh
go run .
```
 
Needs Go 1.27+. Built for Linux.
 
## Shows
 
- **System:** host, OS, kernel, uptime, CPU model, cores and threads
- **Usage:** CPU and temperature, load, memory, swap, battery, disk I/O, network, process count
- **Disks:** used and total per mount
- **Processes:** top 5 by CPU, top 5 by memory
- **Hardware:** device, board, BIOS, GPUs
 
## Notes
 
- Anything the machine doesn't expose (battery, temperature sensors) is hidden.
- GPU names come from `lspci` when installed.
- Process CPU is a percentage of one core, so it can exceed 100.