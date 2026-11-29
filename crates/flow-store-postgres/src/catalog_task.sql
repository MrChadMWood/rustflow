CREATE TABLE flow_native_v1.catalog_task_cut (
    digest text COLLATE "C" PRIMARY KEY,
    task text NOT NULL,
    definition text NOT NULL,
    inputs text NOT NULL,
    output_contract text NOT NULL
);
