package dido.table.beans;

import dido.table.internal.DataTableBasic;
import dido.table.ui.DataTableView;

public class TableViewService {

    private String name;

    private DataTableBasic<?> table;

    private DataTableView<?> dtv;

    public void start() {

        dtv = new DataTableView<>(table);

        dtv.show();
    }

    public void stop() {

        if (dtv != null) {
            dtv.dispose();
            dtv = null;
        }
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public DataTableBasic<?> getTable() {
        return table;
    }

    public void setTable(DataTableBasic<?> table) {
        this.table = table;
    }

    public String toString() {
        return name == null ? "TableViewService" : name;
    }
}
