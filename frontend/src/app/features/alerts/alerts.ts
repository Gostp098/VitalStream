import { Component, inject, signal } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { RouterLink } from '@angular/router';
import { Subject, debounceTime } from 'rxjs';
import { AlertPage, ApiService } from '../../core/services/api';
import { LabelPipe } from '../../shared/pipes/label.pipe';

type SortField = 'ts' | 'severity' | 'patient_id' | 'ward' | 'metric' | 'value' | 'source';

/** Traiter les alertes : liste complète paginée côté serveur, filtres et compteurs exacts. */
@Component({
  selector: 'app-alerts', standalone: true,
  imports: [DecimalPipe, DatePipe, LabelPipe, RouterLink],
  templateUrl: './alerts.html', styleUrl: './alerts.scss',
})
export class AlertsComponent {
  private readonly api = inject(ApiService);
  private readonly patientInput = new Subject<string>();

  readonly page = signal<AlertPage | null>(null);
  readonly facets = signal<Record<'ward' | 'metric' | 'source', string[]>>({ ward: [], metric: [], source: [] });
  readonly loading = signal(true);
  readonly error = signal('');

  readonly filters = signal({ severity: '', ward: '', metric: '', source: '', hours: '', patient: '' });
  readonly sort = signal<{ field: SortField; order: 'asc' | 'desc' }>({ field: 'ts', order: 'desc' });
  readonly pageNumber = signal(1);
  readonly size = 25;
  readonly periods = [
    { value: '', label: 'Toute la période' }, { value: '1', label: 'Dernière heure' },
    { value: '24', label: 'Dernières 24 h' }, { value: '168', label: '7 derniers jours' },
  ];

  constructor() {
    this.api.alertFacets().subscribe({ next: f => this.facets.set(f) });
    this.patientInput.pipe(debounceTime(300)).subscribe(v => this.setFilter('patient', v));
    this.load();
  }

  setFilter(key: keyof ReturnType<typeof this.filters>, value: string): void {
    this.filters.update(f => ({ ...f, [key]: value }));
    this.pageNumber.set(1);
    this.load();
  }

  onPatient(value: string): void { this.patientInput.next(value.trim()); }

  sortBy(field: SortField): void {
    this.sort.update(s => ({ field, order: s.field === field && s.order === 'desc' ? 'asc' : 'desc' }));
    this.pageNumber.set(1);
    this.load();
  }

  ariaSort(field: SortField): string {
    const s = this.sort();
    return s.field !== field ? 'none' : s.order === 'asc' ? 'ascending' : 'descending';
  }

  goTo(page: number): void {
    const max = this.page()?.pages ?? 1;
    this.pageNumber.set(Math.min(Math.max(1, page), max));
    this.load();
  }

  reset(): void {
    this.filters.set({ severity: '', ward: '', metric: '', source: '', hours: '', patient: '' });
    this.pageNumber.set(1);
    this.load();
  }

  private load(): void {
    this.loading.set(true);
    const f = this.filters();
    this.api.alerts({
      ...f, hours: f.hours || null, page: this.pageNumber(), size: this.size,
      sort: this.sort().field, order: this.sort().order,
    }).subscribe({
      next: p => { this.page.set(p); this.loading.set(false); this.error.set(''); },
      error: e => { this.error.set(e.error?.detail || 'Chargement impossible'); this.loading.set(false); },
    });
  }
}
