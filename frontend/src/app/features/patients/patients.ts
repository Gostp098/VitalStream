import { Component, inject, signal } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { Router, RouterLink } from '@angular/router';
import { Subject, debounceTime } from 'rxjs';
import { ApiService, Page, PatientRow } from '../../core/services/api';
import { LabelPipe } from '../../shared/pipes/label.pipe';
import { ago } from '../../shared/charts/colors';

export const RISK_LABELS: Record<string, string> = { high: 'Élevé', moderate: 'Modéré', low: 'Faible' };

/** Trouver un patient et ouvrir son dossier. Les constantes sont dans la fiche patient. */
@Component({
  selector: 'app-patients', standalone: true,
  imports: [DecimalPipe, DatePipe, LabelPipe, RouterLink],
  templateUrl: './patients.html', styleUrl: './patients.scss',
})
export class Patients {
  private readonly api = inject(ApiService);
  private readonly router = inject(Router);
  private readonly search$ = new Subject<string>();

  readonly page = signal<Page<PatientRow> | null>(null);
  readonly loading = signal(true);
  readonly error = signal('');
  readonly q = signal('');
  readonly ward = signal('');
  readonly risk = signal('');
  readonly pageNumber = signal(1);
  readonly wards = ['cardiologie', 'reanimation', 'urgences', 'pediatrie', 'medecine_generale', 'bloc_operatoire'];
  readonly riskLabels = RISK_LABELS;
  readonly ago = ago;

  constructor() {
    this.search$.pipe(debounceTime(300)).subscribe(v => { this.q.set(v); this.pageNumber.set(1); this.load(); });
    this.load();
  }

  onSearch(value: string): void { this.search$.next(value.trim()); }
  setWard(value: string): void { this.ward.set(value); this.pageNumber.set(1); this.load(); }
  setRisk(value: string): void { this.risk.set(value); this.pageNumber.set(1); this.load(); }
  goTo(n: number): void { this.pageNumber.set(Math.min(Math.max(1, n), this.page()?.pages ?? 1)); this.load(); }
  open(id: string): void { void this.router.navigate(['/patients', id]); }

  private load(): void {
    this.loading.set(true);
    this.api.patients({ q: this.q(), ward: this.ward(), risk: this.risk(), page: this.pageNumber(), size: 25 }).subscribe({
      next: p => { this.page.set(p); this.loading.set(false); this.error.set(''); },
      error: e => { this.error.set(e.error?.detail || 'Chargement impossible'); this.loading.set(false); },
    });
  }
}
