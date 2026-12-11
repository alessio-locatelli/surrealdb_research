from datetime import datetime
from typing import Annotated

from annotated_types import Ge, Gt, Interval, Len, MinLen, Timezone

type NonNegativeInt = Annotated[int, Ge(0)]
type PositiveInt = Annotated[int, Gt(0)]
type NonNegativeFloat = Annotated[float, Ge(0)]
type PositiveFloat = Annotated[float, Gt(0)]
type Probability = Annotated[float, Interval(ge=0, le=1)]
type NonEmptyStr = Annotated[str, MinLen(1)]
type StopCode = Annotated[str, Len(3, 3)]
type OperatorCode = Annotated[str, Len(2, 2)]
type CurrencyCode = Annotated[str, Len(3, 3)]
type AwareDatetime = Annotated[datetime, Timezone(...)]
type NaiveDatetime = Annotated[datetime, Timezone(None)]
