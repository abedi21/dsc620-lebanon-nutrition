# Category mapping

`category_mapping.csv` is the one place where Open Food Facts categories and
USDA FoodData Central categories meet. Every other part of the pipeline reads it.

| Column | Meaning |
|---|---|
| `priority` | When a product carries several mapped tags, the lowest number wins (a chocolate biscuit is a biscuit). |
| `category_key` | Our key, used in `dim_category` and the fact table. |
| `label` | Name shown in the dashboard. |
| `off_tags` | Open Food Facts category tags, separated by `\|`; a product matches if it carries any of them (taxonomy: https://world.openfoodfacts.org/categories). Products carry every ancestor of their category, so a parent tag catches its children. |
| `usda_queries` | Search terms sent to USDA for this category, separated by `\|`; one search per term. |
| `usda_food_categories` | USDA branded-food categories accepted for this row, separated by `\|`. A USDA search result in any other category is set aside with the reason `usda_category_not_mapped`: searching "cookies" also returns cookie ice cream. |
| `notes` | Why the row is drawn the way it is. |

## How the categories were chosen (24 Nov 2026)

The first mapping used narrow categories (breads, sodas, yogurts...). With real
data only 1 of 8 reached the minimum sample in Lebanon: of 4,222 Lebanese
products, 1,198 have sugar and salt values and only 373 of those carry any
category. `explore_categories.py` listed the tags those 373 use most; the rows
above are the most common ones that are also comparable across markets. Three
rows stay below the minimum (salty snacks, breakfast cereals, cheeses): the
dashboard shows them as too few rather than compare them.

A data test checks that every row exists on both sides: at least one Open Food
Facts product carries `off_tag`, and at least one USDA food has one of the
`usda_food_categories`.
