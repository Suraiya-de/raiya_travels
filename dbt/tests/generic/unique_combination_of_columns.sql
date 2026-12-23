{#
    Fails when two or more rows share the same values in all the given columns.

    Used on (source, sale_id): a sale is identified by WHO sent it and THEIR id,
    so NS001 from NorthStar and NS001 from AeroLink are different sales, but two
    NorthStar rows with sale_id NS001 are not. Staging removes exact duplicate
    rows, so any row this test returns is the same sale with a different value
    (e.g. a different amount), which must stop the pipeline.

    Usage (model level):
        data_tests:
          - unique_combination_of_columns:
              arguments:
                combination_of_columns: [source, sale_id]
#}
{% test unique_combination_of_columns(model, combination_of_columns) %}

select
    {{ combination_of_columns | join(', ') }},
    count(*) as n_rows
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1

{% endtest %}
