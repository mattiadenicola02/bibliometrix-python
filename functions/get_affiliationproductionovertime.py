from www.services import *


def get_affiliation_production_over_time(df, top_k_affiliations):
    """
    Generate a plot of affiliation's production over time.

    Args:
        df: A DataFrame object containing the data.
        top_k_affiliations: The number of top affiliations to display.  

    Returns:
        A Plotly figure object representing the affiliation's production over time.
    """
    # Ensure the affiliation-university tag (AU_UN) exists. It is a derived
    # field (extracted from C1), NOT part of the standardized ETL schema, so it
    # must be computed on demand for every source. Without this the function
    # raised KeyError: 'AU_UN' on all databases.
    data = df.get()
    if "AU_UN" not in data.columns:
        df = metaTagExtraction(df, "AU_UN")
        data = df.get()

    # Affiliations require C1 data: sources without affiliations (e.g. some
    # Lens exports) yield an all-empty AU_UN. Return a placeholder rather than
    # building an empty plot that would crash on .max() of an empty frame.
    empty_msg = "No affiliation data available for this dataset."
    if "AU_UN" not in data.columns or data["AU_UN"].notna().sum() == 0:
        return empty_plot(empty_msg), pd.DataFrame(columns=["Affiliation", "Year", "Articles"])

    AFF = data["AU_UN"].dropna().apply(
        lambda x: [aff for aff in (x if isinstance(x, list) else str(x).split(";")) if aff.strip() != ""]
    )
    nAFF = [len(aff) for aff in AFF]

    affiliations = [aff for sublist in AFF for aff in sublist]
    # Repeat the publication year of each *retained* row (AFF.index), not of the
    # full frame, so years stay aligned with affiliations when AU_UN has NaNs.
    years = data.loc[AFF.index, "PY"].repeat(nAFF).values[:len(affiliations)]
    AFFY = pd.DataFrame({
        "Affiliation": affiliations,
        "Year": years
    }).query('Affiliation != "NA"').dropna(subset=["Affiliation", "Year"])

    AFFY = AFFY.groupby(["Affiliation", "Year"]).size().reset_index(name="Articles")
    AFFY = AFFY.pivot(index="Affiliation", columns="Year", values="Articles").fillna(0)
    AFFY = AFFY.stack().reset_index(name="Articles")
    AFFY["Articles"] = AFFY.groupby("Affiliation")["Articles"].cumsum()

    Affselected = AFFY[AFFY["Year"] == AFFY["Year"].max()].nlargest(top_k_affiliations, "Articles")

    AffOverTime = AFFY[AFFY["Affiliation"].isin(Affselected["Affiliation"])]
    AffOverTime["Year"] = AffOverTime["Year"].astype(int)

    # Create the plot
    fig = px.line(
        AffOverTime,
        x="Year",
        y="Articles",
        color="Affiliation",
        labels={"Year": "Year", "Articles": "Cumulative Articles", "Affiliation": "Affiliation"},
    )

    # Customize the layout
    fig.update_layout(
        xaxis=dict(
            tickmode='array',
            tickvals=AffOverTime["Year"].unique()[::max(1, len(AffOverTime["Year"].unique()) // 20)]
        ),
        yaxis_title="Cumulative Articles",
        xaxis_title="Year",
        plot_bgcolor='white',
        title_font_size=24,
        font=dict(color="#444444"),
        margin=dict(l=40, r=40, t=40, b=40),
        height=600,
        legend=dict(
            title="Affiliation",
            orientation="h",
            yanchor="top",
            y=-0.2,
            xanchor="center",
            x=0.5,
            font=dict(size=10)
        )
    )

    # Customize the grid
    fig.update_xaxes(showgrid=True, gridwidth=1, gridcolor='#EFEFEF')
    fig.update_yaxes(showgrid=True, gridwidth=1, gridcolor='#EFEFEF')
    fig = go.FigureWidget(fig)
    fig._config = fig._config | {'modeBarButtonsToRemove': ['pan', 'select', 'lasso2d', 'toImage'],
                                 'displaylogo': False}

    return fig, AffOverTime
