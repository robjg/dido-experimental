package dido.flow.filter;

import java.util.Optional;

public interface FilterClause {

    <T extends Filter> Optional<T> as(Class<T> type);
}
