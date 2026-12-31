// src/app/download-button/download-button.component.ts
import { Component, Input, OnDestroy } from '@angular/core';
import { OrchestratedJob, OrchestrationService } from '../services/orchestration.service';
import { Subscription } from 'rxjs';
import { switchMap, tap } from 'rxjs/operators';

const DOWNLOAD_GROUP = 'callflow_download_files';

interface SystemState {
  key: string;
  label: string;
  icon: string;
  checked: boolean;
  status: 'idle' | 'running' | 'done' | 'failed';
}

type PanelState = 'idle' | 'running' | 'done' | 'failed';

@Component({
  selector: 'app-download-button',
  templateUrl: './download-button.component.html',
  styleUrl: './download-button.component.css'
})
export class DownloadButtonComponent implements OnDestroy {
  /**
   * The form data from UserInputFormComponent.
   * formData.msisdn_list is still a raw string at this point
   * (comma-separated) -- we split it before sending.
   */
  @Input() formData: any = {};
  /** Set on the summary page: export the files of this finished analysis, no new run. */
  @Input() requestId: string | null = null;

  canDownload = false;
  showPanel = false;

  panelState: PanelState = 'idle';
  currentStep = '';
  overallProgress = 0;
  error: string | null = null;
  exportId: string | null = null;   // analysis whose files are exported
  downloading = false;
  sizeKb = 0;
  failedSystems: string[] = [];

  systems: SystemState[] = [
    { key: 'smartcare', label: 'Smartcare',           icon: 'pi-server',   checked: true, status: 'idle' },
    { key: 'npp',       label: 'NPP',                 icon: 'pi-wifi',     checked: true, status: 'idle' },
    { key: 'splunk',    label: 'Splunk',               icon: 'pi-search',   checked: true, status: 'idle' },
    { key: 'viavi',     label: 'Transmission (Viavi)', icon: 'pi-sitemap',  checked: true, status: 'idle' },
    { key: 'remedy',    label: 'Remedy',               icon: 'pi-ticket',   checked: true, status: 'idle' },
  ];

  private sub: Subscription | null = null;
  private zipSub: Subscription | null = null;
  authService: any;

  constructor(private orchestration: OrchestrationService) {
    this.canDownload = this.checkGroupAccess();
  }

  private checkGroupAccess(): boolean {
    try {
      const raw = localStorage.getItem('user');
      if (!raw) return false;
      const user = JSON.parse(raw);
      const groups: any[] = user?.user_details?.user_groups || [];
      return groups.some(g =>
        (typeof g === 'string' ? g : g?.group) === DOWNLOAD_GROUP
      );
    } catch { return false; }
  }

  get selectedKeys(): string[] {
    return this.systems.filter(s => s.checked).map(s => s.key);
  }

  get isFormReady(): boolean {
    return !!(
      this.formData?.msisdn_list &&
      this.formData?.start_date &&
      this.formData?.end_date &&
      this.formData?.Complain_Type
    );
  }

  togglePanel() {
    if (this.panelState === 'running') return;
    this.showPanel = !this.showPanel;
  }

  startExport() {
    if (!this.isFormReady || this.panelState === 'running') return;

    const msisdnArray = (this.formData.msisdn_list as string)
      .split(',').map((x: string) => x.trim()).filter(Boolean);

    const formatDate = (d: Date): string => {
      const yyyy = d.getFullYear();
      const mm = String(d.getMonth() + 1).padStart(2, '0');
      const dd = String(d.getDate()).padStart(2, '0');
      const hh = String(d.getHours()).padStart(2, '0');
      const min = String(d.getMinutes()).padStart(2, '0');
      return `${yyyy}-${mm}-${dd}T${hh}:${min}`;
    };

    const payload = {
      start_date:    formatDate(this.formData.start_date),
      end_date:      formatDate(this.formData.end_date),
      Complain_Type: this.formData.Complain_Type,
      msisdn_list:   msisdnArray,
      complaint_cells: this.formData.complaint_cells || [],
    };

    // Reset system states
    this.systems.forEach(s => s.status = s.checked ? 'running' : 'idle');
    this.panelState = 'running';
    this.currentStep = 'Collecting data...';
    this.overallProgress = 0;
    this.error = null;
    this.exportId = null;
    this.failedSystems = [];
    // Same analysis as "Start Analyzing": it generates the RCA tool's files.
    this.sub = this.orchestration.submit(payload).pipe(
      tap((res) => this.exportId = res.job_id),
      switchMap((res) => this.orchestration.pollJob(res.job_id)),
    ).subscribe({
      next: (job) => this.onJobUpdate(job),
      error: (err) => {
        this.panelState = 'failed';
        this.error = err?.error?.error || err?.message || 'Request failed.';
        this.systems.forEach(s => { if (s.status === 'running') s.status = 'failed'; });
      }
    });
  }

  private onJobUpdate(job: OrchestratedJob) {
    this.overallProgress = job.progress_percent || 0;

    // Same per-system status the summary page shows. PARTIAL: data (and its
    // file) is there, only the analysis is missing.
    const statuses = job.result?.systems || job.systems || {};
    this.systems.forEach(s => {
      if (!s.checked) return;
      const st = statuses[s.key];
      if (st === 'COMPLETED' || st === 'PARTIAL') s.status = 'done';
      else if (st === 'FAILED') s.status = 'failed';
    });

    if (job.status === 'DONE') {
      this.failedSystems = this.systems.filter(s => s.status === 'failed').map(s => s.label);
      this.currentStep = 'Preparing the zip file...';
      this.downloadZip();
    } else if (job.status === 'FAILED') {
      this.panelState = 'failed';
      this.error = job.error || 'Export failed.';
      this.systems.forEach(s => { if (s.status === 'running') s.status = 'failed'; });
    }
  }

  /** Download the RCA files (zip) of the finished analysis. */
  downloadZip() {
    const id = this.requestId || this.exportId;
    if (!id || this.downloading) return;
    this.downloading = true;
    this.error = null;
    const systems = this.requestId ? undefined : this.selectedKeys;
    this.zipSub = this.orchestration.downloadRcaZip(id, systems).subscribe({
      next: (blob) => {
        this.downloading = false;
        this.sizeKb = Math.ceil(blob.size / 1024);
        this.panelState = 'done';
        this.saveBlob(blob, `rca_files_${id}.zip`);
      },
      error: (err) => {
        this.downloading = false;
        this.panelState = 'failed';
        this.error = err?.status === 404
          ? 'No RCA files were generated for this request.'
          : 'The files could not be downloaded.';
      },
    });
  }

  private saveBlob(blob: Blob, name: string) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = name;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  reset() {
    this.panelState = 'idle';
    this.currentStep = '';
    this.overallProgress = 0;
    this.error = null;
    this.exportId = null;
    this.downloading = false;
    this.failedSystems = [];
    this.systems.forEach(s => s.status = 'idle');
    this.sub?.unsubscribe();
    this.sub = null;
    this.zipSub?.unsubscribe();
    this.zipSub = null;
  }

  ngOnDestroy() { this.sub?.unsubscribe(); this.zipSub?.unsubscribe(); }
}