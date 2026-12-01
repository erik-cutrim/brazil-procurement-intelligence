{% test non_negative_when_present(model, column_name) %}
-- Fails for every negative value (nulls and zeros are allowed: sources publish 0 when an
-- amount is not informed, e.g. a confidential estimate).
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null and {{ column_name }} < 0
{% endtest %}
