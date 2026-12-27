"""People and portfolio ownership."""
from typing import Optional

import db_utils as db


class PeopleError(ValueError):
    pass


def list_people():
    return db.list_people()


def create_person(name: str, tax_allowance: Optional[float] = None) -> int:
    name = (name or "").strip()
    if not name:
        raise PeopleError("name is required")
    if any(p == name for p in db.list_people()["name"].tolist()):
        raise PeopleError(f"'{name}' already exists")
    if tax_allowance is not None and tax_allowance < 0:
        raise PeopleError("tax allowance can't be negative")
    return db.insert_person(name, tax_allowance)


def update_person(person_id: int, **fields) -> None:
    person = db.get_person(person_id)
    if not person:
        raise PeopleError(f"person {person_id} not found")
    if "name" in fields:
        name = (fields["name"] or "").strip()
        if not name:
            raise PeopleError("name is required")
        if any(p["name"] == name and p["id"] != person_id for p in db.list_people().to_dict(orient="records")):
            raise PeopleError(f"'{name}' already exists")
        fields["name"] = name
    if fields.get("tax_allowance") is not None and fields["tax_allowance"] < 0:
        raise PeopleError("tax allowance can't be negative")
    if "joint_with" in fields:
        partner = fields["joint_with"]
        if partner == person_id:
            raise PeopleError("a person can't file jointly with themselves")
        if partner is not None and not db.get_person(partner):
            raise PeopleError(f"person {partner} not found")
        # joint filing is mutual: unlink old partners, link the new one back
        old = person.get("joint_with")
        if old and old != partner:
            db.update_person(int(old), joint_with=None)
        if partner is not None:
            p2 = db.get_person(partner)
            if p2.get("joint_with") and p2["joint_with"] != person_id:
                db.update_person(int(p2["joint_with"]), joint_with=None)
            db.update_person(partner, joint_with=person_id)
    db.update_person(person_id, **fields)


def delete_person(person_id: int) -> None:
    person = db.get_person(person_id)
    if not person:
        raise PeopleError(f"person {person_id} not found")
    if len(db.list_people()) <= 1:
        raise PeopleError("the last person can't be deleted")
    if person["portfolios"]:
        raise PeopleError(f"{person['name']} still has {person['portfolios']} portfolio(s) — move them first")
    db.delete_person(person_id)


def assign_portfolio(portfolio_id: int, person_id: int) -> None:
    if not db.get_person(person_id):
        raise PeopleError(f"person {person_id} not found")
    if not (db.list_portfolios()["id"] == portfolio_id).any():
        raise PeopleError(f"portfolio {portfolio_id} not found")
    db.set_portfolio_person(portfolio_id, person_id)
