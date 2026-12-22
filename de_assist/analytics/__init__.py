"""Analytics recipes and their marts (docs/assist/SPEC.md section 5).

A recipe is a pure Python function over named query results (the raw ``D`` numbers); the runner
fetches its inputs, computes, and appends the processed rows to the recipe's ``analytics.*`` mart
with the time it ran and how current its inputs were. Answers cite those rows as ``M`` evidence.
"""

from de_assist.analytics.recipe import (
    Recipe,
    RecipeError,
    RecipeOutputError,
    RecipeParams,
    RecipeParamsError,
    UnknownRecipe,
    get,
    recipe,
    registry,
    specs,
)

__all__ = [
    "Recipe",
    "RecipeError",
    "RecipeOutputError",
    "RecipeParams",
    "RecipeParamsError",
    "UnknownRecipe",
    "get",
    "recipe",
    "registry",
    "specs",
]
