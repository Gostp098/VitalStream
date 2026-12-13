import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { DecimalPipe } from '@angular/common';
import { HttpClient } from '@angular/common/http';
import { API_URL } from '../../core/auth/auth';
interface Patient { patient_id:string; ward:string; age:number; sex:string; latest_vitals:Record<string,number|string|null>; }
@Component({selector:'app-patients',standalone:true,imports:[DecimalPipe],templateUrl:'./patients.html',styleUrl:'./patients.scss'})
export class Patients {
  private readonly http=inject(HttpClient); private readonly cdr=inject(ChangeDetectorRef); patients:Patient[]=[]; searchTerm=''; loading=true; error='';
  constructor(){this.http.get<Patient[]>(`${API_URL}/patients`,{withCredentials:true}).subscribe({next:x=>{this.patients=x;this.loading=false;this.cdr.markForCheck();},error:e=>{this.error=e.error?.detail||'Chargement impossible';this.loading=false;this.cdr.markForCheck();}});}
  get filteredPatients(){const q=this.searchTerm.trim().toLowerCase();return this.patients.filter(p=>`${p.patient_id} ${p.ward}`.toLowerCase().includes(q));}
  get serviceCount(){return new Set(this.patients.map(p=>p.ward)).size;}
}
