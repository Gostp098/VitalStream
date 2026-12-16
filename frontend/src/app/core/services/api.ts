import { Injectable, inject } from '@angular/core';
import { HttpClient, HttpParams } from '@angular/common/http';
import { Observable } from 'rxjs';
import { API_URL } from '../auth/auth';

export type Severity = 'CRITICAL' | 'WARNING';
export type Risk = 'high' | 'moderate' | 'low';

export interface Summary {
  period_hours: number | null; critical: number; warning: number; total: number;
  patients_at_risk: number; patients_in_scope: number; last_alert_ts: string | null; last_data_ts: string | null;
}
export interface TimeBucket { bucket: string; CRITICAL: number; WARNING: number; }
export interface WardCount { ward: string; CRITICAL: number; WARNING: number; total: number; }
export interface TopPatient {
  patient_id: string; ward: string; age: number; total: number; critical: number; critical_recent: number;
  warning_recent: number; last_ts: string; last_metric: string; last_value: number; last_severity: Severity; risk: Risk;
}
export interface Alert {
  patient_id: string; ward: string; metric: string; value: number; severity: Severity;
  rule: string; source: string; status: string; ts: string;
}
export interface Page<T> { items: T[]; total: number; page: number; size: number; pages: number; }
export interface AlertPage extends Page<Alert> { counts: Record<Severity, number>; }
export interface PatientRow {
  patient_id: string; ward: string; age: number; sex: string; alerts_total: number; alerts_critical: number;
  critical_recent?: number; last_alert_ts: string | null; risk: Risk;
}
export interface VitalPoint { t: string; heart_rate: number | null; spo2: number | null; temperature: number | null;
  bp_sys: number | null; bp_dia: number | null; resp_rate: number | null; }
export interface Threshold { warning: { high?: number; low?: number }; critical: { high?: number; low?: number }; }
export interface PatientVitals {
  patient_id: string; hours: number; points: VitalPoint[];
  alerts: { ts: string; metric: string; value: number; severity: Severity; source: string }[];
  thresholds: Record<string, Threshold>;
}
export interface ServiceState { status: 'up' | 'down'; detail: string; response_ms?: number; }
export interface QueryStats { batches_15min: number; avg_duration_ms: number; max_duration_ms: number;
  last_duration_ms: number; last_ts: string; input_rows_per_second: number; }
export interface PipelineHealth {
  checked_at: string; services: Record<string, ServiceState>; queries: Record<string, QueryStats>;
  events_per_minute: { minute: string; events: number }[];
  kafka: { dlq_total?: number; dlq_reasons?: Record<string, number>; dlq_sample?: number;
    logstash_lag?: Record<string, number>; error?: string };
  last_window_start: string | null; last_alert_ts: string | null;
}

/** Appels de l'API VitalStream : tous les calculs sont faits côté serveur, dans le périmètre RBAC. */
@Injectable({ providedIn: 'root' })
export class ApiService {
  private readonly http = inject(HttpClient);

  private get<T>(path: string, params: Record<string, string | number | null | undefined> = {}): Observable<T> {
    let p = new HttpParams();
    for (const [k, v] of Object.entries(params)) if (v !== null && v !== undefined && v !== '') p = p.set(k, String(v));
    return this.http.get<T>(`${API_URL}${path}`, { params: p, withCredentials: true });
  }

  summary(hours?: number) { return this.get<Summary>('/stats/summary', { hours }); }
  timeseries(hours = 24, bucket: 'hour' | '10min' = 'hour') {
    return this.get<{ series: TimeBucket[] }>('/stats/alerts-timeseries', { hours, bucket });
  }
  byWard(hours?: number) { return this.get<WardCount[]>('/stats/alerts-by-ward', { hours }); }
  topPatients(limit = 5) { return this.get<TopPatient[]>('/stats/top-patients', { limit }); }
  alerts(params: Record<string, string | number | null | undefined>) { return this.get<AlertPage>('/alerts', params); }
  alertFacets() { return this.get<Record<'ward' | 'metric' | 'source', string[]>>('/alerts/facets'); }
  patients(params: Record<string, string | number | null | undefined>) { return this.get<Page<PatientRow>>('/patients/search', params); }
  patient(id: string) { return this.get<PatientRow & { sex: string }>(`/patients/${encodeURIComponent(id)}`); }
  patientVitals(id: string, hours: number) { return this.get<PatientVitals>(`/patients/${encodeURIComponent(id)}/vitals`, { hours }); }
  pipelineHealth() { return this.get<PipelineHealth>('/pipeline/health'); }
}
