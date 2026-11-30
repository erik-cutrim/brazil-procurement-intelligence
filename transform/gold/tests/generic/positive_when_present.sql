{% test positive_when_present(model, column_name) %}
-- Fails for every row with a value that is zero or negative (nulls are allowed).
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null and {{ column_name }} <= 0
{% endtest %}
