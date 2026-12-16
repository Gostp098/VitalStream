import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { LabelPipe } from '../../shared/pipes/label.pipe';
import { HttpClient } from '@angular/common/http';
import { RouterLink } from '@angular/router';
import { API_URL, AuthService } from '../../core/auth/auth';

interface Overview { role: string; departments: string[]; patients: number; open_alerts: number; critical_alerts: number; recent_alerts: Record<string, any>[]; }
@Component({ selector: 'app-dashboard', standalone: true, imports: [RouterLink, DecimalPipe, DatePipe, LabelPipe], templateUrl: './dashboard.html', styleUrl: './dashboard.scss' })
export class DashboardComponent {
  private readonly http = inject(HttpClient);
  private readonly cdr = inject(ChangeDetectorRef);
  readonly auth = inject(AuthService);
  overview?: Overview; error = ''; loading = true;
  constructor() { this.http.get<Overview>(`${API_URL}/dashboard/overview`, {withCredentials:true}).subscribe({next: data=>{this.overview=data;this.loading=false;this.cdr.markForCheck();},error:e=>{this.error=e.error?.detail||'API indisponible';this.loading=false;this.cdr.markForCheck();}}); }
  get scopeLabel(): string { const role=this.auth.user()?.role; return role==='admin'?'Supervision globale':role==='operating_room_lead'?'Périmètre du bloc opératoire':role==='physician'?'Patients affectés':role==='nurse'?'Surveillance de votre service':'Périmètre de votre établissement'; }
}
