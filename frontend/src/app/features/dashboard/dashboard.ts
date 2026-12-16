import { Component, computed, inject, signal } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { RouterLink } from '@angular/router';
import { forkJoin } from 'rxjs';
import { AuthService } from '../../core/auth/auth';
import { ApiService, Summary, TimeBucket, TopPatient, WardCount } from '../../core/services/api';
import { ChartComponent } from '../../shared/charts/chart';
import { NEUTRAL, SEVERITY_COLORS, ago, utcTime } from '../../shared/charts/colors';
import { LabelPipe, label } from '../../shared/pipes/label.pipe';

/** Synthèse pour décider en 10 secondes : KPI, tendance, services, patients prioritaires. */
@Component({
  selector: 'app-dashboard', standalone: true,
  imports: [RouterLink, DecimalPipe, DatePipe, LabelPipe, ChartComponent],
  templateUrl: './dashboard.html', styleUrl: './dashboard.scss',
})
export class DashboardComponent {
  private readonly api = inject(ApiService);
  readonly auth = inject(AuthService);
  readonly summary = signal<Summary | null>(null);
  readonly series = signal<TimeBucket[]>([]);
  readonly wards = signal<WardCount[]>([]);
  readonly top = signal<TopPatient[]>([]);
  readonly error = signal('');
  readonly loading = signal(true);
  readonly ago = ago;

  readonly timeChart = computed(() => {
    const rows = this.series();
    return {
      type: 'bar' as const,
      data: {
        labels: rows.map(r => utcTime(r.bucket, true)),
        datasets: (['CRITICAL', 'WARNING'] as const).map(s => ({
          label: label('severity', s), data: rows.map(r => r[s]), backgroundColor: SEVERITY_COLORS[s], stack: 'a',
        })),
      },
      options: {
        plugins: { legend: { position: 'top', align: 'end' } },
        scales: {
          x: { stacked: true, grid: { display: false }, ticks: { maxRotation: 0, autoSkipPadding: 16 }, title: { display: true, text: 'Heure (UTC)' } },
          y: { stacked: true, beginAtZero: true, grid: { color: NEUTRAL.grid }, title: { display: true, text: 'Alertes par heure' }, ticks: { precision: 0 } },
        },
      },
    };
  });

  readonly wardChart = computed(() => {
    const rows = this.wards();
    return {
      type: 'bar' as const,
      data: {
        labels: rows.map(r => label('ward', r.ward)),
        datasets: (['CRITICAL', 'WARNING'] as const).map(s => ({
          label: label('severity', s), data: rows.map(r => r[s]), backgroundColor: SEVERITY_COLORS[s], stack: 'a',
        })),
      },
      options: {
        indexAxis: 'y',
        plugins: { legend: { position: 'top', align: 'end' } },
        scales: {
          x: { stacked: true, beginAtZero: true, grid: { color: NEUTRAL.grid }, title: { display: true, text: "Nombre d'alertes" }, ticks: { precision: 0 } },
          y: { stacked: true, grid: { display: false } },
        },
      },
    };
  });

  constructor() {
    forkJoin({
      summary: this.api.summary(), series: this.api.timeseries(24, 'hour'),
      wards: this.api.byWard(), top: this.api.topPatients(5),
    }).subscribe({
      next: d => {
        this.summary.set(d.summary); this.series.set(d.series.series); this.wards.set(d.wards); this.top.set(d.top);
        this.loading.set(false);
      },
      error: e => { this.error.set(e.error?.detail || 'API indisponible'); this.loading.set(false); },
    });
  }

  get scopeLabel(): string {
    const role = this.auth.user()?.role;
    return role === 'admin' || role === 'chief_physician' ? 'Tout l’établissement'
      : role === 'operating_room_lead' ? 'Bloc opératoire'
      : role === 'physician' ? 'Vos patients' : 'Votre service';
  }
}
