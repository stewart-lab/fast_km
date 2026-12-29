from pydantic import BaseModel, Field
from src.fast_km_exception import FastKmException

MAX_TERMS = 10_000

class ExpandJobParams(BaseModel):
    terms: list[str] = Field(...,  description=f"Terms to expand, as they would be written in a KinderMiner job (at most {MAX_TERMS})")
    id: str | None =   Field(None, description="Optional job ID. If not provided, an ID will be generated.")

def validate_params(params: ExpandJobParams) -> None:
    if not params.terms:
        raise FastKmException('terms is required and must be a non-empty list')
    if len(params.terms) > MAX_TERMS:
        raise FastKmException(f'terms cannot contain more than {MAX_TERMS} terms')
