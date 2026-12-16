import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { HttpClient } from '@angular/common/http';
import { API_URL } from '../../core/auth/auth';
import { LabelPipe, VitalLevelPipe, label } from '../../shared/pipes/label.pipe';

interface Patient { patient_id: string; ward: string; age: number; sex: string; latest_vitals: Record<string, number | string | null>; }

@Component({ selector: 'app-patients', standalone: true, imports: [DecimalPipe, DatePipe, LabelPipe, VitalLevelPipe], templateUrl: './patients.html', styleUrl: './patients.scss' })
export class Patients {
  private readonly http = inject(HttpClient);
  private readonly cdr = inject(ChangeDetectorRef);
  patients: Patient[] = [];
  total: number | null = null;
  searchTerm = '';
  loading = true;
  error = '';

  constructor() {
    this.http.get<Patient[]>(`${API_URL}/patients`, { withCredentials: true }).subscribe({
      next: rows => { this.patients = rows; this.loading = false; this.cdr.markForCheck(); },
      error: e => { this.error = e.error?.detail || 'Chargement impossible'; this.loading = false; this.cdr.markForCheck(); },
    });
    // Total du périmètre (la liste est limitée par l'API aux premiers patients).
    this.http.get<{ patients: number }>(`${API_URL}/dashboard/overview`, { withCredentials: true }).subscribe({
      next: o => { this.total = o.patients; this.cdr.markForCheck(); },
    });
  }

  get filteredPatients(): Patient[] {
    const q = this.searchTerm.trim().toLowerCase();
    return this.patients.filter(p => !q || `${p.patient_id} ${p.ward} ${label('ward', p.ward)}`.toLowerCase().includes(q));
  }

  get serviceCount(): number {
    return new Set(this.patients.map(p => p.ward)).size;
  }
}
