import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { LabelPipe, VitalLevelPipe } from '../../shared/pipes/label.pipe';
import { HttpClient } from '@angular/common/http';
import { API_URL } from '../../core/auth/auth';

interface Vital {
  patient_id: string;
  ward: string;
  window_start: string;
  window_size: string;
  avg_heart_rate: number;
  avg_spo2: number;
  avg_temperature: number;
  avg_bp_sys: number;
  event_count: number;
}

@Component({ selector: 'app-monitoring', standalone: true, imports: [DecimalPipe, DatePipe, LabelPipe, VitalLevelPipe], templateUrl: './monitoring.html', styleUrl: './monitoring.scss' })
export class Monitoring {
  private readonly http = inject(HttpClient);
  private readonly cdr = inject(ChangeDetectorRef);
  vitals: Vital[] = [];
  loading = true;
  error = '';

  get patientCount(): number {
    return new Set(this.vitals.map(row => row.patient_id)).size;
  }

  constructor() {
    this.http.get<Vital[]>(`${API_URL}/dashboard/vitals?limit=200`, { withCredentials: true }).subscribe({
      next: rows => { this.vitals = rows; this.loading = false; this.cdr.markForCheck(); },
      error: error => { this.error = error.error?.detail || 'Chargement impossible'; this.loading = false; this.cdr.markForCheck(); },
    });
  }
}
