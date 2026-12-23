{#
    Fails when the column holds a value below zero.

    A fare cannot be negative. A refund or a sign error in a consolidator's file
    would quietly lower the daily total, so it has to stop the build instead.
    NULLs are left to the not_null test.

    Usage (column level):
        data_tests:
          - not_negative
#}
{% test not_negative(model, column_name) %}

select *
from {{ model }}
where {{ column_name }} < 0

{% endtest %}
