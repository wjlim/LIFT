# Run Only SOP Summary

Summary of the Run Only Standard Operating Procedure and its mapping to LIFT automation via `order_delivery_triggerer_dag.py`.

## 1. Processing Flow

| Step | Action |
|------|--------|
| 0 | Navigate to order dir | `/shared/Analysis/Project/$Order` |
| 1 | Create `list.txt` with LIB NAME, RAW DIR, DIR from LIMS Demulti Report (NON-USE: N only) |
| 2 | Run `novaX_run_rawdata_pipeline_manual.py list.txt -m` |
| 3 | Verify `Merged_*/Job.pass, Order.info, stat.txt, md5sum.txt, $Order_RawData_Stat.xlsx` |
| 4 | Generate report: `./Report_and_Transfer_manual.sh $Order unlink $Merged read_length pe/se` |
| 5 | Generate Deliverable: `manual_deliverable.sh` or `globus_deliverable.sh` |
| 6 | Export PDF report, upload to LIMS |

## 2. Optional Deliverables
### 2.1 Undetermined FASTQ
- Create `Undetermined_L00#` dir in FlowCell directory
- Symlink Undetermined reads from run dir
- Add to `list.txt`, then proceed with normal pipeline

### 2.2 BCL
- SAV summary (all lanes)
- 
### 2.3 Partial BCL
- SAV summary (lane which is including the customers data)
