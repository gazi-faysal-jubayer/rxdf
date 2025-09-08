"""Observable pattern implementation for reactive data structures."""
from typing import Callable, List, Any, Optional
import weakref
from functools import wraps
import threading
from datetime import datetime


class Observable:
    """Base class for reactive observables."""
    
    def __init__(self):
        self._observers: List[weakref.ref] = []
        self._lock = threading.RLock()
        self._update_count = 0
        self._last_update = None
        
    def subscribe(self, observer: Callable[[Any], None]) -> 'Subscription':
        """Subscribe to changes in this observable."""
        with self._lock:
            self._observers.append(weakref.ref(observer))
            return Subscription(self, observer)
    
    def _notify(self, value: Any):
        """Notify all observers of a change."""
        with self._lock:
            self._update_count += 1
            self._last_update = datetime.now()
            
            # Clean up dead references
            self._observers = [ref for ref in self._observers if ref() is not None]
            
            # Notify active observers
            for ref in self._observers:
                observer = ref()
                if observer:
                    try:
                        observer(value)
                    except Exception as e:
                        print(f"Error in observer: {e}")
    
    def unsubscribe(self, observer: Callable):
        """Remove an observer."""
        with self._lock:
            self._observers = [
                ref for ref in self._observers 
                if ref() is not None and ref() != observer
            ]
    
    @property
    def update_count(self) -> int:
        """Number of updates emitted."""
        return self._update_count
    
    @property
    def last_update(self) -> Optional[datetime]:
        """Timestamp of last update."""
        return self._last_update


class Subject(Observable):
    """An observable that can emit values."""
    
    def __init__(self):
        super().__init__()
        self._value = None
        
    def next(self, value: Any):
        """Emit a new value to all observers."""
        self._value = value
        self._notify(value)
        
    @property
    def value(self) -> Any:
        """Current value."""
        return self._value


class Subscription:
    """Represents a subscription to an observable."""
    
    def __init__(self, observable: Observable, observer: Callable):
        self.observable = observable
        self.observer = observer
        
    def unsubscribe(self):
        """Unsubscribe from the observable."""
        self.observable.unsubscribe(self.observer)
        

def reactive_method(method):
    """Decorator to make a method reactive - triggers notifications on changes."""
    @wraps(method)
    def wrapper(self, *args, **kwargs):
        result = method(self, *args, **kwargs)
        if hasattr(self, '_notify'):
            self._notify(self)
        return result
    return wrapper
