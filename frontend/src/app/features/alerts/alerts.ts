import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { LabelPipe, label } from '../../shared/pipes/label.pipe';
import { HttpClient } from '@angular/common/http';
import { API_URL } from '../../core/auth/auth';

interface Alert {
  patient_id: string;
  ward: string;
  metric: string;
  value: number;
  severity: string;
  rule: string;
  source: string;
  status: string;
  ts: string;
}

@Component({ selector: 'app-alerts', standalone: true, imports: [DecimalPipe, DatePipe, LabelPipe], templateUrl: './alerts.html', styleUrl: './alerts.scss' })
export class AlertsComponent {
  private readonly http = inject(HttpClient);
  private readonly cdr = inject(ChangeDetectorRef);
  alerts: Alert[] = [];
  severityFilter = '';
  searchTerm = '';
  loading = true;
  error = '';

  constructor() {
    this.http.get<Alert[]>(`${API_URL}/dashboard/alerts`, { withCredentials: true }).subscribe({
      next: rows => { this.alerts = rows; this.loading = false; this.cdr.markForCheck(); },
      error: error => { this.error = error.error?.detail || 'Chargement impossible'; this.loading = false; this.cdr.markForCheck(); },
    });
  }

  get filteredAlerts(): Alert[] {
    const query = this.searchTerm.toLowerCase().trim();
    return this.alerts.filter(alert =>
      (!this.severityFilter || alert.severity === this.severityFilter) &&
      (!query || `${alert.patient_id} ${alert.ward} ${label('ward', alert.ward)} ${alert.metric} ${label('metric', alert.metric)}`.toLowerCase().includes(query)),
    );
  }

  count(severity: string): number {
    return this.alerts.filter(alert => alert.severity === severity).length;
  }
}
