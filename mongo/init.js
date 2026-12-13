// VitalStream - initialisation MongoDB : collections, index, fiches patients.
// Rejouable sans risque (upserts, createIndex idempotent).
// Lancement manuel :
//   docker compose exec -T mongodb mongosh --quiet /docker-entrypoint-initdb.d/init.js

const vs = db.getSiblingDB("vitalstream");
const WARDS = ["cardiologie", "reanimation", "urgences", "pediatrie", "medecine_generale"];
const N_PATIENTS = 5000;   // couvre le scenario de stress S4 (500 patients utilises par defaut)

// --- Index (cahier des charges, section 7.1) ---------------------------------
vs.patients.createIndex({ patient_id: 1 }, { unique: true });
vs.patients.createIndex({ ward: 1 });

vs.alerts.createIndex({ patient_id: 1, ts: 1 });
vs.alerts.createIndex({ severity: 1 });
vs.alerts.createIndex({ ts: 1 });
// cle naturelle utilisee par les upserts Spark -> ecritures idempotentes
vs.alerts.createIndex({ patient_id: 1, ts: 1, metric: 1, source: 1 }, { unique: true });
// périmètre par service + tri des plus récentes (API /dashboard/alerts, /dashboard/overview)
vs.alerts.createIndex({ ward: 1, ts: -1 });

vs.vitals_agg.createIndex({ patient_id: 1, window_start: 1 });
// dernières fenêtres, globales ou par service (API /dashboard/vitals)
vs.vitals_agg.createIndex({ window_start: -1 });
vs.vitals_agg.createIndex({ ward: 1, window_start: -1 });
vs.vitals_agg.createIndex(
  { patient_id: 1, window_start: 1, window_size: 1 }, { unique: true });

// --- Fiches patients pseudonymisees (donnees synthetiques deterministes) -------
const ops = [];
for (let i = 1; i <= N_PATIENTS; i++) {
  const pid = "P-" + String(i).padStart(4, "0");
  const ward = WARDS[i % WARDS.length];          // meme regle que le simulateur
  const age = ward === "pediatrie" ? 1 + (i * 3) % 15 : 20 + (i * 7) % 65;
  ops.push({
    updateOne: {
      filter: { patient_id: pid },
      update: { $setOnInsert: {
        patient_id: pid,
        age: age,
        sex: i % 2 === 0 ? "F" : "M",
        ward: ward,
        custom_thresholds: null,   // seuils personnalises (optionnel)
        baseline: null             // mise a jour par la detection d'anomalies
      } },
      upsert: true
    }
  });
}
vs.patients.bulkWrite(ops);

print("patients : " + vs.patients.countDocuments());
print("index alerts : " + vs.alerts.getIndexes().length);
print("index vitals_agg : " + vs.vitals_agg.getIndexes().length);