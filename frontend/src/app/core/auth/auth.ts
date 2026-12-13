import { Injectable, inject, signal } from '@angular/core';
import { HttpClient, HttpHeaders } from '@angular/common/http';
import { Router } from '@angular/router';
import { Observable, catchError, of, tap } from 'rxjs';
import { environment } from '../../../environments/environment';

export type Role = 'admin' | 'chief_physician' | 'operating_room_lead' | 'physician' | 'nurse';
export interface User { id: string; email: string; full_name: string; role: Role; departments: string[]; patient_ids: string[]; active: boolean; created_at: string; }
// Keep the API and UI on the same site so the HttpOnly SameSite=Lax session
// cookie is sent when the app is opened on either localhost or 127.0.0.1.
// Build docker (nginx) : environment.apiUrl = '/api', proxy du même origine.
// Côté serveur (prérendu), une URL relative n'a pas d'origine : on garde l'URL absolue.
export const API_URL = typeof window !== 'undefined'
  ? environment.apiUrl ?? `${window.location.protocol}//${window.location.hostname}:8000`
  : 'http://localhost:8000';

@Injectable({ providedIn: 'root' })
export class AuthService {
  private readonly http = inject(HttpClient);
  private readonly router = inject(Router);
  readonly user = signal<User | null>(null);
  readonly busy = signal(false);
  readonly error = signal('');
  private readonly mutationHeaders = new HttpHeaders({ 'X-Requested-With': 'XMLHttpRequest' });

  me(): Observable<User | null> {
    return this.http.get<User>(`${API_URL}/auth/me`, { withCredentials: true }).pipe(
      tap(user => this.user.set(user)),
      catchError(() => { this.user.set(null); return of(null); })
    );
  }
  login(email: string, password: string): Observable<{user: User}> {
    return this.http.post<{user: User}>(`${API_URL}/auth/login`, { email, password }, { withCredentials: true }).pipe(tap(result => this.user.set(result.user)));
  }
  register(full_name: string, email: string, password: string): Observable<unknown> {
    return this.http.post(`${API_URL}/auth/register`, { full_name, email, password }, { headers: this.mutationHeaders, withCredentials: true });
  }
  logout(): void {
    this.http.post(`${API_URL}/auth/logout`, {}, { headers: this.mutationHeaders, withCredentials: true }).subscribe({
      next: () => this.finishLogout(), error: () => this.finishLogout()
    });
  }
  private finishLogout(): void { this.user.set(null); void this.router.navigateByUrl('/login'); }
  roleLabel(role?: Role | null): string {
    return ({ admin: 'Administrateur', chief_physician: 'Médecin-chef', operating_room_lead: 'Chef de bloc', physician: 'Médecin', nurse: 'Infirmier·ère' } as Record<Role, string>)[role ?? 'physician'];
  }
}
