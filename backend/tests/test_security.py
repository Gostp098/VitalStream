from app.main import Role, password_hash, scoped_filter


def test_empty_department_scope_is_fail_closed():
    assert scoped_filter({"role": Role.NURSE, "departments": [], "patient_ids": []}) == {"patient_id": {"$in": []}}


def test_nurse_scope_is_department_only():
    assert scoped_filter({"role": Role.NURSE, "departments": ["reanimation"], "patient_ids": []}) == {"ward": {"$in": ["reanimation"]}}


def test_physician_scope_includes_assigned_patients():
    query = scoped_filter({"role": Role.PHYSICIAN, "departments": [], "patient_ids": ["P-0001"]})
    assert query == {"patient_id": {"$in": ["P-0001"]}}


def test_physician_patient_and_department_scopes_are_intersected():
    query = scoped_filter({"role": Role.PHYSICIAN, "departments": ["cardiology"], "patient_ids": ["P-0001"]})
    assert query == {"$and": [
        {"patient_id": {"$in": ["P-0001"]}},
        {"ward": {"$in": ["cardiology"]}},
    ]}


def test_medical_lead_has_hospital_wide_clinical_scope():
    query = scoped_filter({"role": Role.CHIEF_PHYSICIAN, "departments": ["cardiology"], "patient_ids": []})
    assert query == {}


def test_operating_room_lead_is_limited_to_assigned_departments():
    query = scoped_filter({"role": Role.OPERATING_ROOM_LEAD, "departments": ["surgery"], "patient_ids": []})
    assert query == {"ward": {"$in": ["surgery"]}}


def test_nurse_patient_and_department_scopes_are_intersected():
    query = scoped_filter({"role": Role.NURSE, "departments": ["cardiology"], "patient_ids": ["P-0001"]})
    assert query == {"$and": [
        {"patient_id": {"$in": ["P-0001"]}},
        {"ward": {"$in": ["cardiology"]}},
    ]}


def test_admin_scope_is_global():
    assert scoped_filter({"role": Role.ADMIN, "departments": [], "patient_ids": []}) == {}


def test_password_hash_is_salted_and_verifiable():
    encoded = password_hash.hash("demo password long")
    assert encoded != "demo password long"
    assert password_hash.verify("demo password long", encoded)
    assert not password_hash.verify("wrong password", encoded)
